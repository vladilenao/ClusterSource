"""SPEC-0008: сигналы по объёмам — детекторы, отсев, проверка."""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pandas as pd
import pytest
from conftest import make_config

from cluster_source.collector import DataCollector, Tick
from cluster_source.config import AppConfig, Instrument, InstrumentType, SignalsConfig
from cluster_source.database import MarketDataRepository, SignalRepository
from cluster_source.quality import REASON_STREAM_SILENCE, REASON_UNKNOWN_DIRECTION
from cluster_source.signals import engine as engine_mod
from cluster_source.signals.baseline import (
    Norms,
    Regimes,
    _bars,
    budget_factor,
    budget_levels,
    compute_norms,
)
from cluster_source.signals.detectors import (
    LARGE_AGGRESSOR,
    VOLUME_SPIKE,
    Candidate,
    LargeAggressorDetector,
    VolumeSpikeDetector,
    recheck_large_aggressor,
)
from cluster_source.signals.engine import SignalEngine
from cluster_source.signals.levels import (
    ABSORPTION,
    STACKED_IMBALANCE,
    Bar,
    LevelDetector,
    absorptions,
    stacked_imbalances,
)

UTC = UTC
SBER = Instrument(id="SBER", type=InstrumentType.SHARE, tick_size=0.01, lot_size=10)
SI = Instrument(id="Si", type=InstrumentType.CONTINUOUS_FUTURES, tick_size=1, lot_size=1)
#: Вторник 13.10, 10:31 МСК — основная сессия.
T0 = datetime(2026, 10, 13, 7, 31, tzinfo=UTC)
NORMS = Norms(
    days_final=20,
    days_archive=0,
    aggressor_threshold={"main": 1_000_000.0},
    minute_median={"weekday 10:31": 100.0, "weekday 10:32": 100.0},
    minute_volume_pct={"main": 200.0},
)
FUT_NORMS = replace(NORMS, days_final=15, days_archive=5, aggressor_threshold={"main": 500.0})


def tick(moment: datetime, volume: int, direction: str = "BUY", price: float = 300.0,
         name: str = "SBER") -> Tick:  # fmt: skip
    return Tick(name, moment, price, volume, direction, f"s{moment.timestamp()}")


@pytest.fixture
def cfg(tmp_path: Any) -> AppConfig:
    config = make_config(tmp_path, [SBER, SI])
    return replace(config, signals=SignalsConfig(enabled=True))


# --------------------------------------------------------------------------- #
# Детекторы
# --------------------------------------------------------------------------- #
def test_large_aggressor_parent_order(cfg: AppConfig) -> None:
    """SPEC-0008 A-1: склейка по времени и стороне, порог по нормам, аукционы не участвуют."""
    det = LargeAggressorDetector(SBER, NORMS, cfg.signals)
    t = T0 + timedelta(seconds=5, microseconds=123456)
    assert det.on_tick(tick(t, 300, price=300.0), t) == []  # 900 000 ₽ — ниже порога
    assert det.on_tick(tick(t, 100, price=301.0), t) == []  # та же заявка: 1 201 000 ₽
    nxt = t + timedelta(milliseconds=1)
    out = det.on_tick(tick(nxt, 1, "SELL"), nxt)  # новая заявка закрывает прежнюю
    assert len(out) == 1
    cand = out[0]
    assert (cand.event_type, cand.direction, cand.cls, cand.timeframe) == (
        LARGE_AGGRESSOR, "long", "fast", "tick",
    )  # fmt: skip
    assert (cand.window_from, cand.window_to, cand.moment) == (T0, T0 + timedelta(minutes=1), t)
    p = cand.payload
    assert (p["quantity"], p["trades"], p["size"], p["size_unit"], p["regime"]) == (
        400, 2, 1_201_000.0, "rub", "main",
    )  # fmt: skip
    assert det.flush(nxt + timedelta(seconds=3)) == []  # заявка на 3 000 ₽ — не сигнал

    huge = t + timedelta(seconds=1)
    assert det.on_tick(tick(huge, 100_000, "UNKNOWN"), huge) == []  # аукцион — не агрессия
    assert det.flush(huge + timedelta(seconds=5)) == []

    fut = LargeAggressorDetector(SI, FUT_NORMS, cfg.signals)
    fut.on_tick(tick(t, 600, "SELL", 85000.0, "Si_CONTINUOUS"), t)
    out = fut.flush(t + timedelta(seconds=3))  # заявка закрыта по простою
    assert [(c.direction, c.payload["size"], c.payload["size_unit"]) for c in out] == [
        ("short", 600.0, "contracts")
    ]


def test_volume_spike_same_minute_of_day(cfg: AppConfig) -> None:
    """SPEC-0008 A-2: объём / медиана той же минуты дня ≥ k и ≥ перцентиля режима."""
    det = VolumeSpikeDetector(SBER, NORMS, cfg.signals)
    det.on_tick(tick(T0 + timedelta(seconds=1), 500, "BUY"), T0)
    det.on_tick(tick(T0 + timedelta(seconds=2), 100, "SELL"), T0)
    t1 = T0 + timedelta(minutes=1, seconds=1)
    out = det.on_tick(tick(t1, 250, "BUY"), t1)  # новая минута закрывает прежнюю
    assert len(out) == 1
    cand = out[0]
    assert (cand.event_type, cand.direction, cand.timeframe, cand.bar_closed) == (
        VOLUME_SPIKE, "long", "1m", True,
    )  # fmt: skip
    assert (cand.payload["volume"], cand.payload["ratio"], cand.payload["delta"]) == (600, 6.0, 400)
    det.on_tick(tick(t1, 250, "SELL"), t1)  # 500 / 100 = 5 — порог, дельта 0
    out = det.flush(t1 + timedelta(minutes=1, seconds=5))
    assert [(c.direction, c.payload["ratio"]) for c in out] == [("neutral", 5.0)]

    det.reset()
    det.on_tick(tick(T0, 400, "BUY"), T0)  # 4 × медиана — ниже порога
    assert det.flush(T0 + timedelta(minutes=2)) == []
    det.on_tick(tick(T0 + timedelta(minutes=5), 900, "BUY"), T0)  # 10:36 — нормы нет
    assert det.flush(T0 + timedelta(minutes=7)) == []


# --------------------------------------------------------------------------- #
# Движок: отсев, разветвление, проверка
# --------------------------------------------------------------------------- #
def make_engine(cfg: AppConfig, now: list[datetime]) -> tuple[SignalEngine, Any, Any]:
    repos = {i.storage_name: MarketDataRepository(cfg.storage_root, i) for i in cfg.instruments}
    collectors = {
        i.storage_name: DataCollector(cfg, i, repos[i.storage_name]) for i in cfg.instruments
    }
    signal_repo = SignalRepository(cfg.storage_root)
    engine = SignalEngine(
        cfg, repos, collectors, signal_repo, lambda n: "SiZ6" if n == "Si_CONTINUOUS" else None,
        now=lambda: now[0],
    )  # fmt: skip
    engine._norms = {"SBER": NORMS, "Si_CONTINUOUS": FUT_NORMS}
    return engine, repos, signal_repo


def candidate(moment: datetime = T0 + timedelta(seconds=5)) -> Candidate:
    start = moment.replace(second=0, microsecond=0)
    return Candidate(
        event_type=LARGE_AGGRESSOR, cls="fast", direction="long", timeframe="tick",
        window_from=start, window_to=start + timedelta(minutes=1), bar_closed=False,
        moment=moment, key_extra=moment.isoformat(),
        payload={"trade_time": moment.isoformat().replace("+00:00", "Z"), "side": "BUY",
                 "price_min": 300.0, "price_max": 300.0, "quantity": 1000, "trades": 3,
                 "size": 3_000_000.0, "size_unit": "rub", "threshold": 1_000_000.0,
                 "percentile": 99.9, "regime": "main"},
    )  # fmt: skip


def statuses(signal_repo: SignalRepository) -> list[tuple[str, str | None]]:
    df = signal_repo.read_signals("2000-01-01", "2100-01-01")
    return [
        (status, None if pd.isna(reason) else reason)
        for status, reason in zip(df["status"], df["reason"], strict=True)
    ]


async def test_signal_suppressed_on_degraded(cfg: AppConfig) -> None:
    """SPEC-0008 A-3 (G-3): DEGRADED сейчас, отметка в окне, пауза — сигнал не публикуется."""
    now = [T0 + timedelta(seconds=6)]
    engine, _repos, signal_repo = make_engine(cfg, now)
    quality = engine._collectors["SBER"].quality

    quality.begin(REASON_STREAM_SILENCE, T0 - timedelta(minutes=5), T0)
    await engine.emit("SBER", candidate())
    quality.end(REASON_STREAM_SILENCE, T0 - timedelta(minutes=3))
    await engine.emit("SBER", candidate(T0 + timedelta(minutes=10)))  # чисто: опубликован
    quality.mark(REASON_UNKNOWN_DIRECTION, T0 + timedelta(minutes=20))
    await engine.emit("SBER", candidate(T0 + timedelta(minutes=20, seconds=1)))
    engine._pause("SBER", T0 + timedelta(minutes=30))
    await engine.emit("SBER", candidate(T0 + timedelta(minutes=31, seconds=1)))

    assert statuses(signal_repo) == [
        ("SUPPRESSED", "degraded"),
        ("PENDING", None),
        ("SUPPRESSED", "degraded_minute"),
        ("SUPPRESSED", "signals_paused"),
    ]
    assert signal_repo.outbox_backlog() == 1  # отсеянные в outbox не попадают
    assert engine.suppressed == {"degraded": 1, "degraded_minute": 1, "signals_paused": 1}


def put_verdict(
    repo: MarketDataRepository, minute: datetime, status: str, detail: str = ""
) -> None:
    nxt = minute + timedelta(minutes=1)
    repo.apply_minute_verdict(
        minute.isoformat(), (status, 3, 3, 0, detail), [], [], [], nxt.isoformat()
    )


@pytest.mark.parametrize(
    ("verdict", "detail", "expected"),
    [
        ("VERIFIED", "", ("CONFIRMED", "VERIFIED", None)),
        ("GAP", "extra_trades: 1 с, первая 07:31:05", ("REVOKED", None, "extra_trades")),
        ("GAP", "iss_empty", ("REVOKED", None, "gap")),
        (None, "", ("REVOKED", None, "verification_unavailable")),
    ],
)
async def test_verification_outcomes(
    cfg: AppConfig, verdict: str | None, detail: str, expected: tuple[str, str | None, str | None]
) -> None:
    """SPEC-0008 A-4 (G-4): итог по вердиктам минут окна; ровно один итог к сроку."""
    now = [T0 + timedelta(seconds=6)]
    engine, repos, signal_repo = make_engine(cfg, now)
    await engine.emit("SBER", candidate())
    now[0] = T0 + timedelta(minutes=10)
    await engine.verify_once()
    assert statuses(signal_repo) == [("PENDING", None)]  # вердиктов ещё нет, срок не вышел

    if verdict is not None:
        put_verdict(repos["SBER"], T0, verdict, detail)
    else:
        now[0] = T0 + timedelta(minutes=21)  # срок: конец окна + 20 минут
    await engine.verify_once()
    await engine.verify_once()  # повтор не даёт второго итога
    df = signal_repo.read_signals("2000-01-01", "2100-01-01")
    row = df.iloc[0]
    assert (row["status"], row["outcome"], row["reason"]) == expected
    assert signal_repo.outbox_backlog() == 2  # сигнал и один итог
    events = [json.loads(e[2]) for e in signal_repo.due_events("2100-01-01")]
    assert [e["category"] for e in events] == ["signal", "signal_result"]
    assert events[1]["signal_id"] == events[0]["signal_id"]


@pytest.mark.parametrize("iss_volume", [1000, 10])
async def test_large_aggressor_recheck_on_repaired(cfg: AppConfig, iss_volume: int) -> None:
    """SPEC-0008 A-5: REPAIRED — секунда заявки пересчитывается по сделкам ISS."""
    now = [T0 + timedelta(seconds=6)]
    engine, repos, signal_repo = make_engine(cfg, now)
    await engine.emit("SBER", candidate())
    second = T0 + timedelta(seconds=5)
    repos["SBER"].insert_ticks(
        [{"ticker": "SBER", "timestamp": second, "price": 300.0, "volume": iss_volume,
          "direction": "BUY", "trade_id": "x1", "origin": "iss"}]
    )  # fmt: skip
    put_verdict(repos["SBER"], T0, "REPAIRED", "дозалито 1 сделок")
    now[0] = T0 + timedelta(minutes=18)
    await engine.verify_once()
    row = signal_repo.read_signals("2000-01-01", "2100-01-01").iloc[0]
    if iss_volume == 1000:  # 1000 × 300 × 10 = 3 млн ₽ ≥ порога 1 млн
        assert (row["status"], row["outcome"]) == ("CONFIRMED", "REPAIRED")
    else:
        assert (row["status"], row["reason"]) == ("REVOKED", "repaired_changed_result")


def test_recheck_large_aggressor_untouched_second() -> None:
    """SPEC-0008 A-5: секунда заявки не заменялась — сигнал в силе."""
    payload = {"side": "BUY", "threshold": 1_000_000.0}
    stream = pd.DataFrame(
        {"price": [300.0], "volume": [1], "direction": ["BUY"], "origin": ["stream"]}
    )
    assert recheck_large_aggressor(payload, stream, SBER)
    assert recheck_large_aggressor(payload, stream.iloc[0:0], SBER)


async def test_fanout_overflow_pauses_signals(
    cfg: AppConfig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """SPEC-0008 A-10 (G-2): разветвление не блокирует сбор; переполнение — пауза сигналов."""
    monkeypatch.setattr(engine_mod, "FANOUT_CAPACITY", 2)
    engine, _repos, _signal_repo = make_engine(cfg, [T0])
    collector = engine._collectors["SBER"]
    collector.tick_listener = engine.feed
    trade = type("Trade", (), {"trade_source": "TRADE_SOURCE_EXCHANGE", "time": T0,
                               "price": 300.0, "quantity": 1, "direction": 1})  # fmt: skip
    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await collector.deliver(trade())  # не ждёт детекторов
    assert engine._queue.qsize() == 2
    assert engine._paused["SBER"] == (T0, T0 + timedelta(minutes=2))
    assert "SIGNALS_PAUSED SBER" in caplog.text
    assert engine.gate("SBER", candidate()) == "signals_paused"


class EveryTick:
    """Детектор: кандидат на каждый тик; считает сбросы."""

    def __init__(self) -> None:
        self.resets = 0

    def reset(self) -> None:
        self.resets += 1

    def on_tick(self, t: Tick, now: datetime) -> list[Candidate]:
        return [candidate(t.timestamp)]

    def flush(self, now: datetime) -> list[Candidate]:
        return []


async def drain(engine: SignalEngine) -> None:
    for _ in range(200):
        if engine._queue.empty():
            break
        await asyncio.sleep(0.01)
    await asyncio.sleep(0.05)  # последний тик дописывается в to_thread


async def test_engine_survives_signal_write_error(
    cfg: AppConfig, caplog: pytest.LogCaptureFixture
) -> None:
    """SPEC-0008 G-8: ошибка записи сигнала (диск 20.11) не останавливает движок.

    Тик с ошибкой — ERROR и пауза инструмента, сигнал окна паузы — SUPPRESSED,
    после паузы сигналы выдаются; очередь разветвления не копится.
    """
    now = [T0 + timedelta(seconds=6)]
    engine, _repos, signal_repo = make_engine(cfg, now)
    detector = EveryTick()
    engine._detectors["SBER"] = [detector]
    add_signal = signal_repo.add_signal
    failures = [sqlite3.OperationalError("disk I/O error")]

    def flaky(*args: Any) -> None:
        if failures:
            raise failures.pop()
        add_signal(*args)

    signal_repo.add_signal = flaky
    task = asyncio.create_task(engine.run())
    try:
        with caplog.at_level(logging.WARNING):
            engine.feed("SBER", tick(T0 + timedelta(seconds=5), 1))  # запись падает
            await drain(engine)
            engine.feed("SBER", tick(T0 + timedelta(seconds=10), 1))  # в окне паузы
            await drain(engine)
            now[0] = T0 + timedelta(minutes=3, seconds=6)
            engine.feed("SBER", tick(T0 + timedelta(minutes=3, seconds=5), 1))  # после паузы
            await drain(engine)
        assert not task.done()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert "SIGNAL_ENGINE_ERROR SBER" in caplog.text
    assert "disk I/O error" in caplog.text
    assert "SIGNALS_PAUSED SBER: ошибка движка сигналов" in caplog.text
    assert engine.errors == 1 and detector.resets == 1
    assert statuses(signal_repo) == [("SUPPRESSED", "signals_paused"), ("PENDING", None)]


async def test_engine_restarts_after_loop_failure(
    cfg: AppConfig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """SPEC-0008 G-8: упавший цикл детекторов перезапускается с ERROR, сигналы на паузе."""
    monkeypatch.setattr(engine_mod, "RESTART_DELAY_SEC", 0.0)
    now = [T0 + timedelta(seconds=6)]
    engine, _repos, signal_repo = make_engine(cfg, now)
    engine._detectors["SBER"] = [EveryTick()]
    process = engine.process
    calls = [0]

    async def broken_once(name: str, t: Tick) -> None:
        calls[0] += 1
        if calls[0] == 1:
            raise RuntimeError("сбой цикла")
        await process(name, t)

    monkeypatch.setattr(engine, "process", broken_once)
    task = asyncio.create_task(engine.run())
    try:
        with caplog.at_level(logging.WARNING):
            engine.feed("SBER", tick(T0 + timedelta(seconds=5), 1))  # роняет цикл
            await drain(engine)
            now[0] = T0 + timedelta(minutes=3, seconds=6)
            engine.feed("SBER", tick(T0 + timedelta(minutes=3, seconds=5), 1))
            await drain(engine)
        assert not task.done()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert "SIGNAL_ENGINE_FAILED" in caplog.text
    assert "SIGNALS_PAUSED SBER: перезапуск движка сигналов" in caplog.text
    assert "SIGNALS_PAUSED Si_CONTINUOUS: перезапуск движка сигналов" in caplog.text
    assert engine.errors == 1
    assert statuses(signal_repo) == [("PENDING", None)]


async def test_background_task_failure_logged(caplog: pytest.LogCaptureFixture) -> None:
    """SPEC-0008 G-8: фоновая задача amain, упавшая с ошибкой, — ERROR в лог сразу."""
    from cluster_source.main import log_task_death

    async def engine_loop() -> None:
        raise RuntimeError("database or disk is full")

    with caplog.at_level(logging.ERROR):
        task = asyncio.create_task(engine_loop())
        task.add_done_callback(log_task_death)
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0)  # колбэк — следующей итерацией цикла
    assert "BACKGROUND_TASK_FAILED" in caplog.text and "engine_loop" in caplog.text
    assert "database or disk is full" in caplog.text


# --------------------------------------------------------------------------- #
# Нормы (G-6)
# --------------------------------------------------------------------------- #
async def test_detector_off_without_baseline(
    cfg: AppConfig, caplog: pytest.LogCaptureFixture
) -> None:
    """SPEC-0008 A-9 (G-6): нормы только по get_baseline_days; меньше 5 дней — выключен."""
    repo = MarketDataRepository(cfg.storage_root, SBER)
    days = [date(2026, 10, d) for d in (5, 6, 7, 8, 9)]  # пн–пт
    for k, day in enumerate(days):
        base = datetime(day.year, day.month, day.day, 8, tzinfo=UTC)  # 11:00 МСК
        repo.insert_ticks(
            [{"ticker": "SBER", "timestamp": base + timedelta(seconds=i), "price": 300.0,
              "volume": 1 + i % 7, "direction": "BUY" if i % 2 else "SELL", "trade_id": f"s{i}"}
             for i in range(60)]
        )  # fmt: skip
        if k < 4:
            repo.set_day_verdict(day.isoformat(), "FINAL", (1, 1.0), (1, 1.0), "iss_totals", "")
    assert compute_norms(repo, SBER, cfg.signals) is None  # 4 дня

    engine, _repos, _signal_repo = make_engine(cfg, [T0])
    engine._repos = {"SBER": repo, "Si_CONTINUOUS": engine._repos["Si_CONTINUOUS"]}
    with caplog.at_level(logging.WARNING):
        await engine.refresh_norms()
    assert "SIGNAL_DETECTOR_OFF SBER" in caplog.text
    assert "SBER" not in engine._norms and engine._detectors["SBER"] == []

    repo.set_day_verdict(days[4].isoformat(), "ARCHIVE_CONSISTENT", (1, 1.0), (1, 1.0), "x", "")
    loose = replace(cfg.signals, large_aggressor_percentile=50.0)
    norms = compute_norms(repo, SBER, loose)
    assert norms is not None
    assert (norms.baseline_days, norms.quality) == ({"final": 4, "archive": 1}, "mixed")
    assert set(norms.aggressor_threshold) == {"main"}  # 300 заявок основной сессии
    assert norms.minute_median["weekday 11:00"] > 0


# --------------------------------------------------------------------------- #
# Этап 2: кластерные сигналы (A-11)
# --------------------------------------------------------------------------- #
LEVEL_NORMS = replace(NORMS, level_volume_pct={"main": 10.0}, absorption_threshold={"main": 500.0})


def bar_of(trades: list[tuple[float, float, str]], start: datetime = T0) -> Bar:
    bar = Bar(start, 0.01)
    for price, volume, side in trades:
        bar.add(price, volume, side)
    return bar


def test_stacked_imbalance(cfg: AppConfig) -> None:
    """SPEC-0008 A-11: диагональ 3:1 на 3+ уровнях подряд, малые уровни не считаются."""
    bar = bar_of(
        [
            (300.00, 20, "SELL"), (300.01, 60, "BUY"),  # 60 против 20 — 3:1
            (300.01, 5, "SELL"), (300.02, 40, "BUY"),  # 40 против 5
            (300.02, 1, "SELL"), (300.03, 30, "BUY"),  # 30 против 1
            (300.04, 8, "BUY"),  # 8 < level_min — серия обрывается
        ]
    )  # fmt: skip
    found = stacked_imbalances(bar, 3.0, 3, 10.0)
    assert [(t, d) for t, d, _ in found] == [(STACKED_IMBALANCE, "long")]
    payload = found[0][2]
    assert [lv["price"] for lv in payload["levels"]] == [300.01, 300.02, 300.03]
    assert [lv["ratio"] for lv in payload["levels"]] == [3.0, 8.0, 30.0]
    assert stacked_imbalances(bar, 3.0, 4, 10.0) == []  # нужно 4 уровня
    assert (
        stacked_imbalances(bar_of([(300.00, 25, "SELL"), (300.01, 60, "BUY")]), 3.0, 1, 10.0) == []
    )

    sells = bar_of([(300.10, 50, "SELL"), (300.09, 50, "SELL"), (300.08, 50, "SELL")])
    assert [(t, d) for t, d, _ in stacked_imbalances(sells, 3.0, 3, 10.0)] == [
        (STACKED_IMBALANCE, "short")
    ]


def test_absorption(cfg: AppConfig) -> None:
    """SPEC-0008 A-11: крупные продажи на минимуме бара и закрытие выше — long."""
    trades = [(300.05, 10, "BUY"), (300.00, 700, "SELL"), (300.01, 50, "SELL"),
              (300.03, 20, "BUY")]  # fmt: skip
    found = absorptions(bar_of(trades), 500.0, 2)
    assert [(t, d) for t, d, _ in found] == [(ABSORPTION, "long")]
    payload = found[0][2]
    assert (payload["level_price"], payload["absorbed_side"], payload["level_volume"]) == (
        300.0, "SELL", 700.0,
    )  # fmt: skip
    assert payload["close_distance_ticks"] == 3
    assert absorptions(bar_of(trades), 800.0, 2) == []  # ниже порога нормы
    assert absorptions(bar_of([*trades, (300.01, 1, "BUY")]), 500.0, 2) == []  # закрытие у минимума
    away = [(300.05, 10, "BUY"), (300.00, 1, "SELL"), (300.02, 700, "SELL"), (300.05, 1, "BUY")]
    assert absorptions(bar_of(away), 500.0, 2) == []  # максимум продаж не на минимуме


def test_level_detector_on_bar_close(cfg: AppConfig) -> None:
    """SPEC-0008 A-11: сигналы на закрытии 5-минутного бара; окно — бар."""
    det = LevelDetector(SBER, LEVEL_NORMS, cfg.signals)
    start = T0.replace(minute=30)  # бар 10:30–10:35 МСК
    for i, (price, volume, side) in enumerate(
        [(300.05, 10, "BUY"), (300.00, 700, "SELL"), (300.03, 20, "BUY")]
    ):
        det.on_tick(tick(start + timedelta(seconds=i), volume, side, price), start)
    assert det.flush(start + timedelta(minutes=4)) == []  # бар не закрыт
    (cand,) = det.flush(start + timedelta(minutes=5, seconds=3))
    assert (cand.event_type, cand.cls, cand.timeframe, cand.bar_closed) == (
        ABSORPTION, "level", "5m", True,
    )  # fmt: skip
    assert (cand.window_from, cand.window_to) == (start, start + timedelta(minutes=5))
    assert cand.payload["regime"] == "main"


async def test_level_recheck_on_repaired(cfg: AppConfig) -> None:
    """SPEC-0008 A-11/A-5: кластерный сигнал пересчитывается по сделкам бара в хранилище."""
    now = [T0]
    engine, repos, signal_repo = make_engine(cfg, now)
    engine._norms = {"SBER": LEVEL_NORMS}
    start = T0.replace(minute=30)
    trades = [(300.05, 10, "BUY"), (300.00, 700, "SELL"), (300.03, 20, "BUY")]
    (finding,) = absorptions(bar_of(trades, start), 500.0, 2)
    cand = Candidate(
        ABSORPTION,
        "level",
        "long",
        "5m",
        start,
        start + timedelta(minutes=5),
        True,
        start + timedelta(minutes=5),
        "",
        {**finding[2], "regime": "main"},
    )
    now[0] = start + timedelta(minutes=5, seconds=3)
    await engine.emit("SBER", cand)
    rows = [
        {
            "ticker": "SBER",
            "timestamp": start + timedelta(seconds=i),
            "price": p,
            "volume": v,
            "direction": s,
            "trade_id": f"s{i}",
        }
        for i, (p, v, s) in enumerate(trades)
    ]
    rows.append({"ticker": "SBER", "timestamp": start + timedelta(minutes=4), "price": 300.00,
                 "volume": 5, "direction": "BUY", "trade_id": "x9", "origin": "iss"})  # fmt: skip
    repos["SBER"].insert_ticks(rows)  # дозалита сделка закрытия у минимума — отскока нет
    for minute in range(5):
        put_verdict(repos["SBER"], start + timedelta(minutes=minute), "REPAIRED" if minute == 4
                    else "VERIFIED")  # fmt: skip
    now[0] = start + timedelta(minutes=22)
    await engine.verify_once()
    row = signal_repo.read_signals("2000-01-01", "2100-01-01").iloc[0]
    assert (row["status"], row["reason"]) == ("REVOKED", "repaired_changed_result")


async def test_daily_signal_stats(cfg: AppConfig, caplog: pytest.LogCaptureFixture) -> None:
    """SPEC-0008: ежедневная сводка SIGNAL_STATS — выдано, итоги, отсеяно, задержка итога."""
    now = [T0 + timedelta(seconds=6)]
    engine, repos, _signal_repo = make_engine(cfg, now)
    await engine.emit("SBER", candidate())
    await engine.emit("SBER", candidate(T0 + timedelta(minutes=3)))
    engine._pause("SBER", T0 + timedelta(minutes=10))
    await engine.emit("SBER", candidate(T0 + timedelta(minutes=10, seconds=1)))  # отсеян
    put_verdict(repos["SBER"], T0, "VERIFIED")
    now[0] = T0 + timedelta(minutes=17)
    await engine.verify_once()
    now[0] = T0 + timedelta(minutes=25)
    await engine.verify_once()  # второй — к сроку без вердикта
    with caplog.at_level(logging.INFO):
        await engine.log_daily_stats(T0.date())
        await engine.log_daily_stats(T0.date() + timedelta(days=1))
    assert (
        "SIGNAL_STATS 2026-10-13: выдано 2 {'large_aggressor': 2}, подтверждено 1 {'VERIFIED': 1},"
        " отозвано 1 {'verification_unavailable': 1}, без итога 0, отсеяно 1 {'signals_paused': 1}"
    ) in caplog.text
    assert "SIGNAL_STATS 2026-10-14: сигналов нет" in caplog.text


# --------------------------------------------------------------------------- #
# Бюджет частоты (G-7)
# --------------------------------------------------------------------------- #
def test_budget_factor() -> None:
    """SPEC-0008 A-13 (G-7): множитель — находок не больше бюджета на день, не ниже 1."""
    strengths = [1.0, 1.2, 1.5, 2.0, 3.0, 5.0]
    assert budget_factor(strengths, days=2, budget=3) == 1.0  # 6 ≤ 3 × 2 — как есть
    assert budget_factor(strengths, days=2, budget=None) == 1.0  # без бюджета
    f = budget_factor(strengths, days=2, budget=1)  # разрешено 2: 5.0 и 3.0
    assert 2.0 < f <= 3.0 and sum(s >= f for s in strengths) == 2
    tied = [2.0, 2.0, 2.0, 1.5]  # равные силы не делятся: 3 > 2 — отсекаются все три
    f = budget_factor(tied, days=1, budget=2)
    assert f > 2.0 and sum(s >= f for s in tied) == 0
    assert budget_factor([4.0], days=5, budget=0) > 4.0  # нулевой бюджет — детектор молчит


def test_budget_levels() -> None:
    """SPEC-0008 A-13 (G-7): длина серии дисбаланса — целое, не короче stacked_levels."""
    lengths = [5, 5, 6, 6, 7, 9, 12]
    assert budget_levels(lengths, days=1, budget=10, base=5) == 5
    assert budget_levels(lengths, days=1, budget=3, base=5) == 7  # ≥7: 7, 9, 12
    assert budget_levels(lengths, days=1, budget=2, base=5) == 8  # ≥8: 9, 12
    assert budget_levels(lengths, days=1, budget=None, base=5) == 5


def test_bars_match_streaming_bar(cfg: AppConfig) -> None:
    """SPEC-0008 A-14 (G-7): бары окна норм собираются так же, как в LevelDetector."""
    rows = [(T0 + timedelta(seconds=7 * i), 300.0 + 0.01 * ((i * 7) % 11),
             1 + i % 5, ("BUY", "SELL", "UNKNOWN")[i % 3]) for i in range(120)]  # fmt: skip
    df = pd.DataFrame(rows, columns=["timestamp", "price", "volume", "direction"])
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    built = _bars(df, SBER, cfg.signals, "shares", Regimes(cfg.signals))
    assert len(built) == 3  # 14 минут сделок — три 5-минутных бара
    for regime, bar in built:
        part = df[(df["timestamp"] >= bar.start)
                  & (df["timestamp"] < bar.start + timedelta(minutes=5))]  # fmt: skip
        ref = Bar.from_frame(bar.start, part, SBER.tick_size)
        assert regime == "main"
        assert bar.levels == pytest.approx(ref.levels)
        assert (bar.open, bar.high, bar.low, bar.close) == (ref.open, ref.high, ref.low, ref.close)
        assert (bar.volume, bar.delta) == pytest.approx((ref.volume, ref.delta))


async def test_norms_apply_daily_budget(cfg: AppConfig, caplog: pytest.LogCaptureFixture) -> None:
    """SPEC-0008 A-14 (G-7): нормы прогоняют детектор по окну и поднимают порог до бюджета."""
    repo = MarketDataRepository(cfg.storage_root, SBER)
    days = [date(2026, 10, d) for d in (5, 6, 7, 8, 9)]
    for day in days:
        base = datetime(day.year, day.month, day.day, 8, tzinfo=UTC)  # 11:00 МСК
        repo.insert_ticks(
            [{"ticker": "SBER", "timestamp": base + timedelta(seconds=i), "price": 300.0,
              "volume": 1 + i % 50, "direction": "BUY" if i % 2 else "SELL", "trade_id": f"s{i}"}
             for i in range(60)]
        )  # fmt: skip
        repo.set_day_verdict(day.isoformat(), "FINAL", (1, 1.0), (1, 1.0), "iss_totals", "")
    loose = replace(cfg.signals, large_aggressor_percentile=50.0)  # ~30 находок в день
    plain = compute_norms(repo, SBER, replace(loose, daily_budget={}))
    assert plain is not None and plain.factor(LARGE_AGGRESSOR) == 1.0
    with caplog.at_level(logging.INFO):
        norms = compute_norms(repo, SBER, loose)
    assert norms is not None
    base_threshold = norms.aggressor_threshold["main"]
    assert base_threshold == plain.aggressor_threshold["main"]  # базовый порог не меняется
    factor = norms.factor(LARGE_AGGRESSOR)
    assert factor > 1.0
    sizes = [300.0 * (1 + i % 50) * SBER.lot_size for i in range(60)] * len(days)
    assert sum(s >= base_threshold for s in sizes) > 3 * len(days)
    assert sum(s >= base_threshold * factor for s in sizes) <= 3 * len(days)  # бюджет 3/день
    assert "SIGNAL_BUDGET SBER: large_aggressor ×" in caplog.text
