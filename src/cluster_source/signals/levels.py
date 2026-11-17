"""Кластерные сигналы MVP, этап 2 — класс ``level`` (SPEC-0008).

Бар (по умолчанию 5 минут) раскладывается по ценовым уровням (шаг цены
инструмента): агрессивные покупки, продажи и прочий объём (аукционы,
``UNKNOWN`` — в объём, но не в агрессию). На закрытии бара:

* ``stacked_imbalance`` — диагональный дисбаланс: покупки на P против продаж
  на P − шаг ≥ ``stacked_ratio`` (или продажи на P против покупок на P + шаг)
  на ≥ ``stacked_levels`` уровнях подряд; доминирующий объём уровня — не ниже
  перцентиля ``stacked_level_percentile`` объёмов уровня по нормам.
* ``absorption`` — уровень с наибольшим агрессивным объёмом одной стороны
  лежит на экстремуме бара по ходу агрессии (продажи — на минимуме, покупки —
  на максимуме), его объём ≥ перцентиля ``absorption_percentile`` по нормам,
  закрытие — не ближе ``absorption_close_ticks`` шагов к этому экстремуму.

Те же функции пересчитывают сигнал на исправленных данных (``REPAIRED``):
раскладка по уровням не зависит от точности времени сделок.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from cluster_source.collector import Tick
from cluster_source.config import Instrument, SignalsConfig
from cluster_source.signals.bars import (
    ABSORPTION,
    STACKED_IMBALANCE,
    Bar,
    Finding,
    absorptions,
    bar_start,
    stacked_imbalances,
)
from cluster_source.signals.baseline import Norms, Regimes, market_of
from cluster_source.signals.detectors import MINUTE_GRACE, Candidate

__all__ = [
    "ABSORPTION",
    "CLASS_LEVEL",
    "STACKED_IMBALANCE",
    "Bar",
    "Finding",
    "LevelDetector",
    "absorptions",
    "bar_start",
    "evaluate_bar",
    "recheck_level",
    "stacked_imbalances",
]

CLASS_LEVEL = "level"


def evaluate_bar(
    bar: Bar,
    norms: Norms,
    config: SignalsConfig,
    market: str,
    regimes: Regimes | None = None,
) -> list[Finding]:
    """Сигналы закрытого бара по нормам режима (нет нормы — детектор режима молчит)."""
    regime = (regimes or Regimes(config)).regime(bar.start, market) or ""
    found: list[Finding] = []
    level_min = norms.level_volume_pct.get(regime)
    # SPEC-0008 G-7: длина серии и порог поглощения — с учётом бюджета частоты.
    levels_min = norms.stacked_levels or config.stacked_levels
    if level_min is not None:
        for finding in stacked_imbalances(bar, config.stacked_ratio, levels_min, level_min):
            finding[2]["levels_min"] = levels_min
            found.append(finding)
    threshold = norms.absorption_threshold.get(regime)
    if threshold is not None:
        factor = norms.factor(ABSORPTION)
        for finding in absorptions(bar, threshold * factor, config.absorption_close_ticks):
            finding[2]["budget_factor"] = round(factor, 4)
            found.append(finding)
    for _type, _direction, payload in found:
        payload["regime"] = regime
    return found


def recheck_level(event_type: str, direction: str, payload: dict[str, Any], bar: Bar) -> bool:
    """Сигнал в силе на исправленных данных бара: те же пороги из ``payload``."""
    if event_type == STACKED_IMBALANCE:
        found = stacked_imbalances(
            bar,
            float(payload["ratio_min"]),
            len(payload["levels"]),
            float(payload["level_min"]),
        )
    else:
        found = absorptions(bar, float(payload["threshold"]), int(payload["min_close_ticks"]))
    return any(t == event_type and d == direction for t, d, _ in found)


class LevelDetector:
    """Кластерные сигналы на закрытии бара ``level_bar_minutes``."""

    def __init__(
        self,
        instrument: Instrument,
        norms: Norms,
        config: SignalsConfig,
        regimes: Regimes | None = None,
    ) -> None:
        self._instrument = instrument
        self._norms = norms
        self._config = config
        self._regimes = regimes or Regimes(config)
        self._market = market_of(instrument)
        self._minutes = config.level_bar_minutes
        self.reset()

    def reset(self) -> None:
        self._bar: Bar | None = None

    def on_tick(self, tick: Tick, now: datetime) -> list[Candidate]:
        start = bar_start(tick.timestamp, self._minutes)
        out: list[Candidate] = []
        if self._bar is not None and start > self._bar.start:
            out = self._close()
        if self._bar is None:
            self._bar = Bar(start, self._instrument.tick_size)
        if start == self._bar.start:
            self._bar.add(tick.price, float(tick.volume), tick.direction)
        return out

    def flush(self, now: datetime) -> list[Candidate]:
        if self._bar is not None and now >= self._end(self._bar) + MINUTE_GRACE:
            return self._close()
        return []

    def _end(self, bar: Bar) -> datetime:
        return bar.start + timedelta(minutes=self._minutes)

    def _close(self) -> list[Candidate]:
        bar, self._bar = self._bar, None
        if bar is None:
            return []
        end = self._end(bar)
        return [
            Candidate(
                event_type=event_type,
                cls=CLASS_LEVEL,
                direction=direction,
                timeframe=f"{self._minutes}m",
                window_from=bar.start,
                window_to=end,
                bar_closed=True,
                moment=end,
                key_extra="",
                payload=payload,
            )
            for event_type, direction, payload in evaluate_bar(
                bar, self._norms, self._config, self._market, self._regimes
            )
        ]
