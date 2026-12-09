"""Кластерные бары: классификатор ``bars-v1`` (SPEC-0017).

Модуль без ввода-вывода, часов и состояния: им пользуются API (``/api/v1/bars``),
поток ``cluster.bars`` (SPEC-0018) и пересчёт истории — одним кодом (G-1).

* :func:`build_footprints` — бары таймфрейма из таблицы тиков (сетка UTC от
  эпохи, как свечи робота, G-4);
* :func:`classify` — метка типа и силы, дырка, супер-бар, эффект и место дельты
  по footprint одного бара (G-2, G-3);
* :func:`bar_quality` — качество и ревизия бара по отметкам минут, вердиктам
  сверки и дня.

Все сравнения — по целым номерам уровней, без допусков.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

#: Таймфреймы баров → минуты (те же, что у ``/candles``).
TF_MINUTES: dict[str, int] = {"1m": 1, "5m": 5, "15m": 15, "1h": 60}
#: Правила ничьей POC; в ``bars-v1`` — одно.
POC_TIE_RULES = ("nearest_to_body",)

LABELS = tuple(
    f"{kind}{direction}{grade}" for kind in "DS" for direction in "UD" for grade in (1, 2, 3)
) + ("NONE",)

NONE = "NONE"
NONE_QUALITY = "quality"
NONE_NO_LEVELS = "no_levels"
NONE_DOJI = "doji"
NONE_POC_TIE = "poc_tie"
NONE_POC_MIDDLE = "poc_middle"

QUALITY_OK = "ok"
QUALITY_DEGRADED = "degraded"
QUALITY_GAP = "gap"
REVISION_PRELIMINARY = "preliminary"
REVISION_FINAL = "final"

STRENGTHENS = "strengthens"
WEAKENS = "weakens"

#: Положения (POC, дельта) в ответе — 4 знака: для отображения, правила сравнивают уровни.
POS_DIGITS = 4


@dataclass(frozen=True)
class BarParams:
    """Параметры классификатора (секция ``bars:`` конфигурации)."""

    min_body_levels: int = 1
    super_min_gap_levels: int = 1
    poc_tie: str = "nearest_to_body"


@dataclass(frozen=True)
class Footprint:
    """Footprint одного бара в номерах уровней.

    ``levels[k] = (покупки, продажи)``; сделки без стороны в уровни не входят, но
    входят в Open/High/Low/Close (``*_k`` — уровни этих цен).
    """

    open_k: int
    high_k: int
    low_k: int
    close_k: int
    levels: Mapping[int, tuple[float, float]] = field(default_factory=dict)


@dataclass(frozen=True)
class BarClass:
    """Результат :func:`classify` — поля контракта бара, зависящие от правил."""

    label: str
    kind: str | None
    direction: str | None
    grade: int | None
    none_reason: str | None
    poc_k: int | None
    poc_body_pos: float | None
    poc_bar_pos: float | None
    gap_levels: int | None
    super: bool
    delta_effect: str | None
    delta_peak_pos: float | None


def _pos(num: int, den: int) -> float:
    return round(num / den, POS_DIGITS)


def _poc(fp: Footprint, lo: int, hi: int) -> tuple[int | None, bool]:
    """POC и признак неразрешённой ничьей (правило ``nearest_to_body``).

    Из уровней с наибольшим объёмом: ближайший к телу ``[lo, hi]``, затем — к его
    середине; двое симметричных — ничья (возвращается нижний).
    """
    volumes = {k: b + s for k, (b, s) in fp.levels.items() if b + s > 0}
    if not volumes:
        return None, False
    top = max(volumes.values())

    def key(k: int) -> tuple[int, int]:
        to_body = lo - k if k < lo else k - hi if k > hi else 0
        return to_body, abs(2 * k - lo - hi)

    candidates = sorted(k for k, v in volumes.items() if v == top)
    best = min(key(k) for k in candidates)
    winners = [k for k in candidates if key(k) == best]
    return winners[0], len(winners) > 1


def _delta_peak(fp: Footprint, delta: float) -> float | None:
    """Место дельты: уровень с наибольшей по модулю дельтой знака дельты бара
    (ничья — ближе к середине бара, затем нижний); 0 — Low, 1 — High."""
    span = fp.high_k - fp.low_k
    if delta == 0 or span <= 0:
        return None
    sign = 1.0 if delta > 0 else -1.0
    same = {k: (b - s) * sign for k, (b, s) in fp.levels.items() if (b - s) * sign > 0}
    if not same:
        return None
    top = max(same.values())
    peak = min(
        (k for k, v in same.items() if v == top),
        key=lambda k: (abs(2 * k - fp.low_k - fp.high_k), k),
    )
    return _pos(peak - fp.low_k, span)


def classify(fp: Footprint, params: BarParams, quality_ok: bool = True) -> BarClass:
    """Метка бара ``bars-v1`` (SPEC-0017 G-1, G-2, G-3).

    Чистая функция: одинаковый вход — одинаковый результат. ``quality_ok = False``
    (неполные минуты) — метка ``NONE``, измеренные поля остаются.
    """
    lo, hi = min(fp.open_k, fp.close_k), max(fp.open_k, fp.close_k)
    body = hi - lo
    span = fp.high_k - fp.low_k
    delta = sum(b - s for b, s in fp.levels.values())
    poc_k, tie = _poc(fp, lo, hi)
    doji = body < params.min_body_levels
    poc_body_pos = None if poc_k is None or doji else _pos(poc_k - lo, body)
    poc_bar_pos = None if poc_k is None or span <= 0 else _pos(poc_k - fp.low_k, span)

    # SPEC-0017 G-3, G-2: причины NONE — по порядку таблицы спецификации.
    reason: str | None = None
    if not quality_ok:
        reason = NONE_QUALITY
    elif poc_k is None:
        reason = NONE_NO_LEVELS
    elif doji:
        reason = NONE_DOJI
    elif tie:
        reason = NONE_POC_TIE

    kind: str | None = None
    grade: int | None = None
    gap: int | None = None
    bull = fp.close_k > fp.open_k
    if reason is None and poc_k is not None:
        # SPEC-0017 G-2: смещение POC от Open в сторону Close, тело — в уровнях.
        x = (poc_k - fp.open_k) * (1 if bull else -1)
        if x < 0:
            kind, grade, gap = "D", 1, -x - 1
        elif x == 0:
            kind, grade = "D", 2
        elif 2 * x < body:
            kind, grade = "D", 3
        elif 2 * x == body:
            reason = NONE_POC_MIDDLE
        elif x < body:
            kind, grade = "S", 3
        elif x == body:
            kind, grade = "S", 2
        else:
            kind, grade, gap = "S", 1, x - body - 1

    if kind is None or grade is None:
        return BarClass(
            label=NONE,
            kind=None,
            direction=None,
            grade=None,
            none_reason=reason,
            poc_k=poc_k,
            poc_body_pos=poc_body_pos,
            poc_bar_pos=poc_bar_pos,
            gap_levels=None,
            super=False,
            delta_effect=None,
            delta_peak_pos=_delta_peak(fp, delta),
        )
    direction = "U" if bull else "D"
    effect: str | None = None
    if delta != 0:
        along = (delta > 0) == bull
        effect = STRENGTHENS if along == (kind == "D") else WEAKENS
    return BarClass(
        label=f"{kind}{direction}{grade}",
        kind=kind,
        direction=direction,
        grade=grade,
        none_reason=None,
        poc_k=poc_k,
        poc_body_pos=poc_body_pos,
        poc_bar_pos=poc_bar_pos,
        gap_levels=gap,
        super=gap is not None and gap >= params.super_min_gap_levels,
        delta_effect=effect,
        delta_peak_pos=_delta_peak(fp, delta),
    )


# ---------------------------------------------------------------------- #
# Бары из тиков
# ---------------------------------------------------------------------- #
@dataclass(frozen=True)
class RawBar:
    """Бар таймфрейма по тикам: OHLCV (в ценах, как ``/candles``) и footprint."""

    open_time: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    delta: int
    footprint: Footprint


def level_of(price: float, tick_size: float, level_step_ticks: int) -> int:
    """Номер уровня цены: ``floor(round(цена / шаг цены) / шаг уровней)``."""
    return int(round(price / tick_size)) // level_step_ticks


def build_footprints(
    ticks: pd.DataFrame, tf: str, tick_size: float, level_step_ticks: int
) -> list[RawBar]:
    """Бары ``tf`` из тиков (``timestamp`` UTC, ``price``, ``volume``, ``direction``).

    Начало бара — UTC, округлённое вниз от эпохи (SPEC-0017 G-4); цены — по шагу
    инструмента, как в ``/candles`` (G-5). Бары без сделок не возвращаются.
    """
    if ticks.empty:
        return []
    df = ticks.sort_values("timestamp", kind="stable").reset_index(drop=True)
    ts = pd.to_datetime(df["timestamp"], utc=True)
    t_idx = (df["price"].astype(float) / tick_size).round().astype(np.int64)
    direction = df["direction"].astype(str).str.upper()
    volume = df["volume"].astype(np.int64)
    frame = pd.DataFrame(
        {
            # SPEC-0017 G-4: сетка от эпохи — как CandleScheduler._floor робота и /candles.
            "bar": ts.dt.floor(f"{TF_MINUTES[tf]}min"),
            "t": t_idx,
            "k": t_idx // level_step_ticks,
            "volume": volume,
            "buy": np.where(direction == "BUY", volume, 0),
            "sell": np.where(direction == "SELL", volume, 0),
        }
    )
    ohlc = frame.groupby("bar", sort=True).agg(
        t_open=("t", "first"),
        t_high=("t", "max"),
        t_low=("t", "min"),
        t_close=("t", "last"),
        volume=("volume", "sum"),
        buy=("buy", "sum"),
        sell=("sell", "sum"),
    )
    cells = frame.groupby(["bar", "k"], sort=True)[["buy", "sell"]].sum()
    levels: dict[pd.Timestamp, dict[int, tuple[float, float]]] = {}
    for (bar, k), buy, sell in zip(cells.index, cells["buy"], cells["sell"], strict=True):
        if buy or sell:
            levels.setdefault(bar, {})[int(k)] = (float(buy), float(sell))
    out: list[RawBar] = []
    cols = {c: ohlc[c].to_numpy(dtype=np.int64) for c in ohlc.columns}
    for i, bar in enumerate(ohlc.index):
        stamp = pd.Timestamp(bar)
        t_open, t_high = int(cols["t_open"][i]), int(cols["t_high"][i])
        t_low, t_close = int(cols["t_low"][i]), int(cols["t_close"][i])
        out.append(
            RawBar(
                open_time=stamp.to_pydatetime(),
                open=float(t_open) * tick_size,
                high=float(t_high) * tick_size,
                low=float(t_low) * tick_size,
                close=float(t_close) * tick_size,
                volume=int(cols["volume"][i]),
                delta=int(cols["buy"][i]) - int(cols["sell"][i]),
                footprint=Footprint(
                    open_k=t_open // level_step_ticks,
                    high_k=t_high // level_step_ticks,
                    low_k=t_low // level_step_ticks,
                    close_k=t_close // level_step_ticks,
                    levels=levels.get(stamp, {}),
                ),
            )
        )
    return out


# ---------------------------------------------------------------------- #
# Качество и ревизия
# ---------------------------------------------------------------------- #
@dataclass(frozen=True)
class BarQuality:
    quality: str
    reasons: list[str]
    revision: str


def bar_quality(
    open_time: datetime,
    tf: str,
    marks: Mapping[datetime, Iterable[str]],
    gap_minutes: set[datetime],
    final_days: set[str],
    verified_until: datetime | None,
) -> BarQuality:
    """Качество и ревизия бара (SPEC-0017 «Качество и ревизия», G-3).

    ``marks`` — минуты ``DEGRADED`` с причинами (SPEC-0004), ``gap_minutes`` —
    минуты с вердиктом ``GAP`` (SPEC-0005), ``final_days`` — UTC-дни с вердиктом
    ``FINAL`` (SPEC-0006). День ``FINAL`` сверен целиком: ``ok`` и ``final``.
    """
    end = open_time + timedelta(minutes=TF_MINUTES[tf])
    if open_time.strftime("%Y-%m-%d") in final_days:
        return BarQuality(QUALITY_OK, [], REVISION_FINAL)
    minutes = [open_time + timedelta(minutes=i) for i in range(TF_MINUTES[tf])]
    reasons: set[str] = set()
    for minute in minutes:
        reasons.update(r for r in marks.get(minute, ()) if r)
    gap = any(minute in gap_minutes for minute in minutes)
    if gap:
        reasons.add(QUALITY_GAP)
    quality = QUALITY_GAP if gap else QUALITY_DEGRADED if reasons else QUALITY_OK
    revision = (
        REVISION_FINAL
        if verified_until is not None and end <= verified_until
        else REVISION_PRELIMINARY
    )
    return BarQuality(quality, sorted(reasons), revision)
