"""Нормы детекторов по окну окончательных дней (SPEC-0008, SPEC-0001 G-3).

Окно — ``reader.get_baseline_days``: ``FINAL`` первыми, добор
``ARCHIVE_CONSISTENT`` (SPEC-0006). Нормы считаются отдельно для режима торгов
(утро / основная / вечер / выходные): уровни активности сессий различаются в
разы. Торговый день понедельника включает сессии субботы и воскресенья.
"""

from __future__ import annotations

import logging
import math
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd

from cluster_source.config import Direction, Instrument, InstrumentType, SignalsConfig
from cluster_source.database import MarketDataRepository
from cluster_source.iss import MSK
from cluster_source.reader import get_baseline_days
from cluster_source.schedule import WEEKEND, Regimes, regime_of, regimes_of
from cluster_source.signals.bars import ABSORPTION, STACKED_IMBALANCE, Bar, absorptions
from cluster_source.signals.bars import stacked_imbalances as find_stacked

__all__ = ["WEEKEND", "Regimes", "regime_of", "regimes_of"]

logger = logging.getLogger(__name__)

#: Меньше стольких родительских заявок режима — порог не считается (детектор режима выключен).
MIN_PARENT_ORDERS = 200
#: Меньше стольких минут со сделками в режиме — перцентиль минутного объёма не считается.
MIN_MINUTES = 30
#: Меньше стольких уровней баров в режиме — пороги кластерных сигналов не считаются.
MIN_LEVELS = 200
#: Имена детекторов с порогом-множителем (SPEC-0008 G-7); у дисбаланса — длина серии.
LARGE_AGGRESSOR = "large_aggressor"
VOLUME_SPIKE = "volume_spike"


def market_of(instrument: Instrument) -> str:
    return "shares" if instrument.type == InstrumentType.SHARE else "forts"


def minute_slot(moment: datetime) -> str:
    """Минута дня МСК с видом дня: ``weekday 10:31`` / ``weekend 12:00``."""
    local = moment.astimezone(MSK)
    kind = WEEKEND if local.weekday() >= 5 else "weekday"
    return f"{kind} {local:%H:%M}"


def parent_sizes(df: pd.DataFrame, instrument: Instrument) -> pd.DataFrame:
    """Родительские заявки: сделки с одинаковым временем и стороной (без ``UNKNOWN``).

    Размер — в рублях у акций (``Σ price × volume × lot_size``), в контрактах у
    фьючерсов. Колонки: ``timestamp``, ``direction``, ``volume``, ``size``,
    ``trades``, ``price_min``, ``price_max``.
    """
    known = df.loc[df["direction"] != Direction.UNKNOWN.value]
    if known.empty:
        return pd.DataFrame(
            columns=["timestamp", "direction", "volume", "size", "trades", "price_min", "price_max"]
        )
    known = known.assign(notional=known["price"] * known["volume"])
    grouped = known.groupby(["timestamp", "direction"], sort=True).agg(
        volume=("volume", "sum"),
        notional=("notional", "sum"),
        trades=("volume", "size"),
        price_min=("price", "min"),
        price_max=("price", "max"),
    )
    grouped = grouped.reset_index()
    if instrument.type == InstrumentType.SHARE:
        grouped["size"] = grouped["notional"] * instrument.lot_size
    else:
        grouped["size"] = grouped["volume"].astype(float)
    return grouped.drop(columns=["notional"])


@dataclass(frozen=True)
class Norms:
    """Нормы инструмента по окну ``baseline_days``."""

    days_final: int
    days_archive: int
    #: Порог размера родительской заявки по режиму (перцентиль ``large_aggressor_percentile``).
    aggressor_threshold: dict[str, float] = field(default_factory=dict)
    #: Медиана объёма минуты дня по слоту ``minute_slot`` (дни без сделок — нули).
    minute_median: dict[str, float] = field(default_factory=dict)
    #: Перцентиль ``volume_spike_percentile`` минутных объёмов по режиму.
    minute_volume_pct: dict[str, float] = field(default_factory=dict)
    #: Этап 2: перцентиль ``stacked_level_percentile`` объёмов уровня бара по режиму.
    level_volume_pct: dict[str, float] = field(default_factory=dict)
    #: Этап 2: перцентиль ``absorption_percentile`` агрессивного объёма стороны на уровне.
    absorption_threshold: dict[str, float] = field(default_factory=dict)
    #: SPEC-0008 G-7: множитель базового порога детектора (нет ключа — 1).
    budget_factor: dict[str, float] = field(default_factory=dict)
    #: SPEC-0008 G-7: наименьшая длина серии дисбаланса (``None`` — ``stacked_levels``).
    stacked_levels: int | None = None

    def factor(self, detector: str) -> float:
        return self.budget_factor.get(detector, 1.0)

    @property
    def days(self) -> int:
        return self.days_final + self.days_archive

    @property
    def quality(self) -> str:
        """``pure`` — только ``FINAL``; ``mixed`` — есть ``ARCHIVE_CONSISTENT`` (SPEC-0006)."""
        return "pure" if self.days_archive == 0 else "mixed"

    @property
    def baseline_days(self) -> dict[str, int]:
        return {"final": self.days_final, "archive": self.days_archive}


def budget_factor(
    strengths: Sequence[float] | np.ndarray, days: int, budget: float | None
) -> float:
    """Множитель порога по бюджету частоты (SPEC-0008 G-7).

    ``strengths`` — силы находок окна при базовом пороге (≥ 1). Наименьший
    множитель ≥ 1, при котором находок с силой ≥ множителя не больше
    ``budget × days``; равные силы не делятся (иначе бюджет был бы превышен).
    """
    if budget is None or days <= 0:
        return 1.0
    allowed = math.floor(budget * days + 1e-9)
    values = np.sort(np.asarray(strengths, dtype=float))[::-1]
    values = values[values >= 1.0]
    if len(values) <= allowed:
        return 1.0
    edge = values[allowed]  # первая лишняя находка
    above = values[values > edge]
    if above.size == 0:
        return float(np.nextafter(edge, np.inf))
    return float((above.min() + edge) / 2)  # между последней разрешённой и лишней


def budget_levels(lengths: Sequence[int], days: int, budget: float | None, base: int) -> int:
    """Наименьшая длина серии дисбаланса ≥ ``base`` в пределах бюджета (SPEC-0008 G-7)."""
    if budget is None or days <= 0:
        return base
    allowed = math.floor(budget * days + 1e-9)
    counts = np.asarray(lengths, dtype=int)
    level = base
    while int((counts >= level).sum()) > allowed:
        level += 1
    return level


def _calendar_days(trade_date: date) -> list[date]:
    """Календарные дни торгового дня: понедельник включает субботу и воскресенье."""
    days = [trade_date]
    for back in (1, 2):
        prev = trade_date - timedelta(days=back)
        if prev.weekday() >= 5:
            days.append(prev)
    return days


def compute_norms(
    repo: MarketDataRepository,
    instrument: Instrument,
    config: SignalsConfig,
    regimes: Regimes | None = None,
) -> Norms | None:
    """Нормы по окну ``get_baseline_days`` (блокирующий вызов — через ``to_thread``).

    ``None`` — дней в окне меньше ``baseline_min_days``: детекторы инструмента
    выключены (SPEC-0008 G-6).
    """
    window = get_baseline_days(repo, n=config.baseline_days)
    if len(window) < config.baseline_min_days:
        return None
    market = market_of(instrument)
    regime_map = regimes or Regimes(config)  # SPEC-0012 G-3: режим — по расписанию дня
    sizes: dict[str, list[np.ndarray]] = defaultdict(list)
    minute_volumes: dict[str, list[np.ndarray]] = defaultdict(list)
    per_slot: dict[str, list[float]] = defaultdict(list)
    level_totals: dict[str, list[np.ndarray]] = defaultdict(list)
    level_sides: dict[str, list[np.ndarray]] = defaultdict(list)
    day_kinds: dict[str, int] = defaultdict(int)
    #: SPEC-0008 G-7: минуты (режим, слот, объём) и бары окна для прогона детекторов.
    minute_rows: list[tuple[np.ndarray, np.ndarray, np.ndarray]] = []
    bars: list[tuple[str, Bar]] = []
    for trade_date, _status in window:
        for day in _calendar_days(trade_date):
            df = repo.read_day(day.isoformat())
            if df.empty:
                continue
            kind = WEEKEND if day.weekday() >= 5 else "weekday"
            day_kinds[kind] += 1
            parents = parent_sizes(df, instrument)
            labels = regime_map.labels(parents["timestamp"], market)
            values = parents["size"].to_numpy(dtype=float)
            for regime in set(labels) - {""}:
                sizes[str(regime)].append(values[labels == regime])
            minutes = df.groupby(df["timestamp"].dt.floor("min"))["volume"].sum()
            stamps = pd.Series(minutes.index)
            minute_labels = regime_map.labels(stamps, market)
            volumes = minutes.to_numpy(dtype=float)
            for regime in set(minute_labels) - {""}:
                minute_volumes[str(regime)].append(volumes[minute_labels == regime])
            local = stamps.dt.tz_convert(MSK)
            slots = np.where(local.dt.weekday >= 5, "weekend ", "weekday ") + local.dt.strftime(
                "%H:%M"
            ).to_numpy(dtype=str)
            for slot, volume in zip(slots, volumes, strict=True):
                per_slot[str(slot)].append(float(volume))
            minute_rows.append((np.asarray(minute_labels, dtype=str), slots, volumes))
            bars += _bars(df, instrument, config, market, regime_map)
            totals, sides = _level_volumes(df, instrument, config, market, regime_map)
            for regime, values in totals.items():
                level_totals[regime].append(values)
            for regime, values in sides.items():
                level_sides[regime].append(values)
    thresholds = {
        regime: float(np.percentile(np.concatenate(parts), config.large_aggressor_percentile))
        for regime, parts in sizes.items()
        if sum(len(p) for p in parts) >= MIN_PARENT_ORDERS
    }
    pct = {
        regime: float(np.percentile(np.concatenate(parts), config.volume_spike_percentile))
        for regime, parts in minute_volumes.items()
        if sum(len(p) for p in parts) >= MIN_MINUTES
    }
    medians: dict[str, float] = {}
    for slot, slot_volumes in per_slot.items():
        days_of_kind = day_kinds[slot.split(" ", 1)[0]]
        padded = slot_volumes + [0.0] * max(0, days_of_kind - len(slot_volumes))  # без сделок
        medians[slot] = float(np.median(padded))
    level_pct = _percentiles(level_totals, config.stacked_level_percentile, MIN_LEVELS)
    absorption = _percentiles(level_sides, config.absorption_percentile, MIN_LEVELS)
    final = sum(1 for _, status in window if status == "FINAL")
    norms = Norms(final, len(window) - final, thresholds, medians, pct, level_pct, absorption)
    return _apply_budget(norms, instrument, config, len(window), sizes, minute_rows, bars)


def _apply_budget(
    norms: Norms,
    instrument: Instrument,
    config: SignalsConfig,
    days: int,
    sizes: dict[str, list[np.ndarray]],
    minute_rows: list[tuple[np.ndarray, np.ndarray, np.ndarray]],
    bars: list[tuple[str, Bar]],
) -> Norms:
    """Прогон детекторов по окну с базовыми порогами и множители бюджета (SPEC-0008 G-7)."""
    budget = config.daily_budget
    strengths: dict[str, list[float]] = defaultdict(list)
    for regime, parts in sizes.items():  # large_aggressor: размер / порог режима
        threshold = norms.aggressor_threshold.get(regime)
        if threshold is None or threshold <= 0:
            continue
        values = np.concatenate(parts)
        strengths[LARGE_AGGRESSOR] += (values[values >= threshold] / threshold).tolist()
    ratio = config.volume_spike_ratio
    for labels, slots, volumes in minute_rows:  # volume_spike: оба условия с запасом
        for regime, slot, volume in zip(labels, slots, volumes, strict=True):
            pct = norms.minute_volume_pct.get(str(regime))
            median = norms.minute_median.get(str(slot))
            if pct is None or median is None or pct <= 0 or ratio <= 0:
                continue
            strength = min(volume / max(median, 1.0) / ratio, volume / pct)
            if strength >= 1.0:
                strengths[VOLUME_SPIKE].append(float(strength))
    lengths: list[int] = []
    for regime, bar in bars:  # кластерные — на закрытых барах окна
        level_min = norms.level_volume_pct.get(regime)
        if level_min is not None:
            for _t, _d, payload in find_stacked(
                bar, config.stacked_ratio, config.stacked_levels, level_min
            ):
                lengths.append(len(payload["levels"]))
        threshold = norms.absorption_threshold.get(regime)
        if threshold is not None and threshold > 0:
            for _t, _d, payload in absorptions(bar, threshold, config.absorption_close_ticks):
                strengths[ABSORPTION].append(float(payload["level_volume"]) / threshold)
    factors = {
        name: budget_factor(strengths[name], days, budget.get(name))
        for name in (LARGE_AGGRESSOR, VOLUME_SPIKE, ABSORPTION)
    }
    levels = budget_levels(lengths, days, budget.get(STACKED_IMBALANCE), config.stacked_levels)

    def rate(found: int) -> str:
        return f"{found / days:.1f}" if days else "0"

    def after(name: str) -> int:
        return sum(1 for v in strengths[name] if v >= factors[name])

    logger.info(
        "SIGNAL_BUDGET %s: large_aggressor ×%.2f (%s→%s/день), volume_spike ×%.2f (%s→%s),"
        " stacked_imbalance ≥%d (%s→%s), absorption ×%.2f (%s→%s)",
        instrument.storage_name,
        factors[LARGE_AGGRESSOR], rate(len(strengths[LARGE_AGGRESSOR])),
        rate(after(LARGE_AGGRESSOR)),
        factors[VOLUME_SPIKE], rate(len(strengths[VOLUME_SPIKE])), rate(after(VOLUME_SPIKE)),
        levels, rate(len(lengths)), rate(sum(1 for n in lengths if n >= levels)),
        factors[ABSORPTION], rate(len(strengths[ABSORPTION])), rate(after(ABSORPTION)),
    )  # fmt: skip
    return Norms(
        norms.days_final,
        norms.days_archive,
        norms.aggressor_threshold,
        norms.minute_median,
        norms.minute_volume_pct,
        norms.level_volume_pct,
        norms.absorption_threshold,
        budget_factor={k: v for k, v in factors.items() if v != 1.0},
        stacked_levels=levels if levels != config.stacked_levels else None,
    )


def _bars(
    df: pd.DataFrame,
    instrument: Instrument,
    config: SignalsConfig,
    market: str,
    regime_map: Regimes,
) -> list[tuple[str, Bar]]:
    """Закрытые бары ``level_bar_minutes`` дня (как у :class:`LevelDetector`) с режимом.

    Собираются векторно: уровни — суммы покупок / продаж / прочего на шаге цены,
    OHLC — по сделкам бара во времени.
    """
    if df.empty:
        return []
    ordered = df.sort_values("timestamp", kind="stable")
    start = ordered["timestamp"].dt.floor(f"{config.level_bar_minutes}min")
    volume = ordered["volume"].astype(float)
    buy = volume.where(ordered["direction"] == Direction.BUY.value, 0.0)
    sell = volume.where(ordered["direction"] == Direction.SELL.value, 0.0)
    frame = pd.DataFrame(
        {
            "bar": start,
            "level": (ordered["price"] / instrument.tick_size).round().astype("int64"),
            "buy": buy,
            "sell": sell,
            "other": volume - buy - sell,
        }
    )
    cells = frame.groupby(["bar", "level"], sort=True)[["buy", "sell", "other"]].sum()
    cells = cells.reset_index()
    prices = ordered.groupby(start)["price"].agg(["first", "max", "min", "last"])
    totals = pd.DataFrame({"volume": volume, "delta": buy - sell}).groupby(start).sum()
    labels = regime_map.labels(pd.Series(prices.index), market)
    # Ячейки отсортированы по бару: границы баров — где меняется код бара.
    codes = pd.factorize(cells["bar"], sort=True)[0]
    bounds = [0, *(np.flatnonzero(np.diff(codes)) + 1).tolist(), len(cells)]
    levels = cells["level"].to_numpy(dtype=np.int64)
    sides = cells[["buy", "sell", "other"]].to_numpy(dtype=float)
    ohlc = prices[["first", "max", "min", "last"]].to_numpy(dtype=float)
    sums = totals[["volume", "delta"]].to_numpy(dtype=float)
    starts = [pd.Timestamp(t).to_pydatetime() for t in prices.index]
    out: list[tuple[str, Bar]] = []
    for i, regime in enumerate(labels):
        if not regime:
            continue
        lo, hi = bounds[i], bounds[i + 1]
        bar = Bar(
            start=starts[i],
            tick_size=instrument.tick_size,
            levels={int(levels[j]): sides[j].tolist() for j in range(lo, hi)},
            open=ohlc[i, 0],
            high=ohlc[i, 1],
            low=ohlc[i, 2],
            close=ohlc[i, 3],
            volume=sums[i, 0],
            delta=sums[i, 1],
        )
        out.append((str(regime), bar))
    return out


def _percentiles(
    parts: dict[str, list[np.ndarray]], percentile: float, minimum: int
) -> dict[str, float]:
    return {
        regime: float(np.percentile(np.concatenate(chunks), percentile))
        for regime, chunks in parts.items()
        if sum(len(c) for c in chunks) >= minimum
    }


def _level_volumes(
    df: pd.DataFrame,
    instrument: Instrument,
    config: SignalsConfig,
    market: str,
    regime_map: Regimes,
) -> tuple[dict[str, np.ndarray], dict[str, np.ndarray]]:
    """Объёмы уровней баров ``level_bar_minutes`` по режиму: всего на уровне и
    агрессивный объём каждой стороны (ненулевой) — для этапа 2 SPEC-0008."""
    bars = df["timestamp"].dt.floor(f"{config.level_bar_minutes}min")
    level = (df["price"] / instrument.tick_size).round().astype("int64")
    buy = df["volume"].where(df["direction"] == Direction.BUY.value, 0.0)
    sell = df["volume"].where(df["direction"] == Direction.SELL.value, 0.0)
    frame = pd.DataFrame({"bar": bars, "level": level, "total": df["volume"], "buy": buy,
                          "sell": sell})  # fmt: skip
    cells = frame.groupby(["bar", "level"], sort=False).sum().reset_index()
    labels = regime_map.labels(cells["bar"], market)
    totals: dict[str, np.ndarray] = {}
    sides: dict[str, np.ndarray] = {}
    for regime in set(labels) - {""}:
        part = cells.loc[labels == regime]
        totals[str(regime)] = part["total"].to_numpy(dtype=float)
        both = np.concatenate(
            [part["buy"].to_numpy(dtype=float), part["sell"].to_numpy(dtype=float)]
        )
        sides[str(regime)] = both[both > 0]
    return totals, sides
