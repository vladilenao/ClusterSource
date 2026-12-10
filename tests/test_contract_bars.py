"""SPEC-0019: кластерные бары конкретных контрактов фьючерсов (хранилища SPEC-0014)."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from conftest import make_config
from test_bars_stream import FakeRedis, Harness, keys

from cluster_source import bars_stream as bs
from cluster_source import cluster_bars as cb
from cluster_source import main as main_mod
from cluster_source import reader
from cluster_source.bars_stream import stream_names
from cluster_source.config import (
    AppConfig,
    BarsConfig,
    BarsStreamConfig,
    BatchConfig,
    FuturesMeta,
    Instrument,
    InstrumentType,
    IssConfig,
)
from cluster_source.database import MarketDataRepository
from cluster_source.quality import REASON_CONTRACT_ROLL

UTC = UTC
#: Вторник 13.10.2026, 10:00 МСК.
T = datetime(2026, 10, 13, 7, 0, tzinfo=UTC)
DAY = T.date()
SI = Instrument(id="Si", type=InstrumentType.CONTINUOUS_FUTURES, tick_size=1, lot_size=1)
BR = Instrument(id="BR", type=InstrumentType.CONTINUOUS_FUTURES, tick_size=0.01, lot_size=1)
SBER = Instrument(id="SBER", type=InstrumentType.SHARE, tick_size=0.01, lot_size=10)
UID_Z6 = "5bcff194-f10d-4314-b9ee-56b7fdb344fd"
UID_H7 = "8d3b4a3e-63c5-4e2b-9d7c-1f0a6c2e9b11"
UID_U6 = "0d1c2b3a-4f5e-6d7c-8b9a-0a1b2c3d4e5f"


def storage(ticker: str, start: date, end: date, underlying: str = "Si") -> Instrument:
    return Instrument(
        id=ticker,
        type=InstrumentType.FUTURES_CONTRACT,
        tick_size=1,
        lot_size=1,
        underlying=underlying,
        window=(start, end),
    )


SIU6 = storage("SiU6", date(2026, 8, 8), date(2026, 9, 17))
SIZ6 = storage("SiZ6", date(2026, 8, 8), date(2026, 12, 17))
SIH7 = storage("SiH7", date(2026, 9, 18), date(2027, 3, 18))


def si_config(tmp_path: Path, step: int = 5) -> AppConfig:
    return replace(
        make_config(tmp_path, [SI]),
        bars=BarsConfig(timeframes=("5m",), level_step_ticks_by_instrument={"Si": step}),
    )


def si_rows(start: datetime, name: str) -> list[dict[str, object]]:
    """Сделки Si 07:00–07:08: DU-бар 5m (объём внизу тела) и следующий бар."""
    s = timedelta(seconds=10)
    rows = [
        (start, 80010.0, 2, "BUY"),
        (start + s, 80000.0, 40, "SELL"),
        (start + 2 * s, 80002.0, 30, "BUY"),
        (start + timedelta(minutes=2), 80020.0, 1, "BUY"),
        (start + timedelta(minutes=4, seconds=50), 80031.0, 2, "BUY"),
        (start + timedelta(minutes=6), 80040.0, 5, "SELL"),
        (start + timedelta(minutes=7), 80035.0, 6, "SELL"),
    ]
    return [
        {"ticker": name, "timestamp": ts, "price": p, "volume": v, "direction": d,
         "trade_id": f"s{ts.timestamp()}_{i}"}
        for i, (ts, p, v, d) in enumerate(rows)
    ]  # fmt: skip


def comparable(row: dict[str, object]) -> dict[str, object]:
    """Бар без ключа хранилища и ссылок — поля, которые ДОЛЖНЫ совпасть (G-2)."""
    out = dict(cb.bar_resource(row))
    out.pop("instrument")
    out.pop("_links")
    return out


# --------------------------------------------------------------------------- #
# G-2: тот же бар, шаг уровней актива
# --------------------------------------------------------------------------- #
def test_contract_bar_equals_continuous(tmp_path: Path) -> None:
    """SPEC-0019 A-2 (G-2): в день, когда контракт активен в склейке и сделки совпадают,
    бар хранилища контракта = бар непрерывного (кроме instrument); шаг уровней — от
    актива (level_step_ticks_by_instrument[Si]), а не по тикеру контракта."""
    cfg = si_config(tmp_path)
    cont = MarketDataRepository(cfg.storage_root, SI)
    contract = MarketDataRepository(cfg.storage_root, SIZ6)
    cont.insert_ticks(si_rows(T, "Si_CONTINUOUS"))
    contract.insert_ticks(si_rows(T, "SiZ6"))
    cont.save_active_contract(DAY.isoformat(), "SiZ6", "nearest", None, T.isoformat())
    for repo in (cont, contract):
        repo.save_uid("SiZ6", UID_Z6, "FUTSI1226000", T.isoformat())
    now = T + timedelta(hours=1)
    end = T + timedelta(minutes=10)

    ours = reader.get_cluster_bars(cfg, contract, "SiZ6", T, end, "5m", now)
    theirs = reader.get_cluster_bars(cfg, cont, "Si_CONTINUOUS", T, end, "5m", now)
    assert len(ours) == 2
    assert [comparable(r) for r in ours] == [comparable(r) for r in theirs]
    first = ours[0]
    assert (first["instrument"], first["secid"], first["uid"]) == ("SiZ6", "SiZ6", UID_Z6)
    assert first["level_step"] == 5.0  # SPEC-0019 G-2: шаг актива Si = 5 тиков
    assert cfg.bars.step_of(SIZ6) == 5 and cfg.bars.step_for("SiZ6") == 1


# --------------------------------------------------------------------------- #
# G-3: качество и сверка — свои
# --------------------------------------------------------------------------- #
def test_contract_bar_own_quality(tmp_path: Path) -> None:
    """SPEC-0019 A-3 (G-3): отметка contract_roll непрерывного ряда не попадает в бар
    контракта; качество и ревизия — из отметок, вердиктов минут и verified_until самого
    хранилища."""
    cfg = si_config(tmp_path)
    cont = MarketDataRepository(cfg.storage_root, SI)
    contract = MarketDataRepository(cfg.storage_root, SIH7)
    cont.insert_ticks(si_rows(T, "Si_CONTINUOUS"))
    contract.insert_ticks(si_rows(T, "SiH7"))
    cont.save_active_contract(DAY.isoformat(), "SiH7", "volume", None, T.isoformat())
    # Склейка перешла на SiH7 в 07:01 — отметка ролла только у непрерывного ряда.
    cont.save_quality([((T + timedelta(minutes=1)).isoformat(), REASON_CONTRACT_ROLL)], [])
    now = T + timedelta(hours=1)
    end = T + timedelta(minutes=10)

    roll = reader.get_cluster_bars(cfg, cont, "Si_CONTINUOUS", T, end, "5m", now)
    assert (roll[0]["quality"], roll[0]["label"]) == ("degraded", "NONE")
    ours = reader.get_cluster_bars(cfg, contract, "SiH7", T, end, "5m", now)
    assert [r["quality"] for r in ours] == ["ok", "ok"]
    assert ours[0]["label"] != "NONE"

    # Своя отметка (stream_gap) и своя сверка (verified_until) — свои.
    contract.save_quality([((T + timedelta(minutes=6)).isoformat(), "stream_gap")], [])
    contract.set_meta("recon_verified_until", (T + timedelta(minutes=5)).isoformat())
    ours = reader.get_cluster_bars(cfg, contract, "SiH7", T, end, "5m", now)
    assert [(r["quality"], r["revision"]) for r in ours] == [
        ("ok", "final"),
        ("degraded", "preliminary"),
    ]


# --------------------------------------------------------------------------- #
# G-6: uid всех контрактов
# --------------------------------------------------------------------------- #
def test_contract_uid_saved_in_storage(tmp_path: Path) -> None:
    """SPEC-0019 A-6 (G-6): uid истёкшего контракта сохранён в его хранилище (и в
    непрерывном ряду) и попадает в бар хранилища; без сети на чтении."""
    cfg = si_config(tmp_path)
    repos = {
        "Si_CONTINUOUS": MarketDataRepository(cfg.storage_root, SI),
        "SiU6": MarketDataRepository(cfg.storage_root, SIU6),
        "SiZ6": MarketDataRepository(cfg.storage_root, SIZ6),
    }
    futures = {
        "SiU6": FuturesMeta("SiU6", "SPBFUT", date(2026, 9, 18), "FUTSI0926000",
                            date(2026, 9, 17), UID_U6),
        "SiZ6": FuturesMeta("SiZ6", "SPBFUT", date(2026, 12, 18), "FUTSI1226000",
                            date(2026, 12, 17), UID_Z6),
        "SiH7": FuturesMeta("SiH7", "SPBFUT", date(2027, 3, 19), "FUTSI0327000",
                            date(2027, 3, 18), UID_H7),
    }  # fmt: skip
    main_mod.save_contract_uids(cfg, repos, futures)
    assert repos["SiU6"].uids() == {"SiU6": UID_U6}
    assert repos["SiZ6"].uids() == {"SiZ6": UID_Z6}
    assert repos["Si_CONTINUOUS"].uids() == {"SiU6": UID_U6, "SiZ6": UID_Z6, "SiH7": UID_H7}

    old = datetime(2026, 9, 10, 7, 0, tzinfo=UTC)
    repos["SiU6"].insert_ticks(si_rows(old, "SiU6"))
    (bar, _next) = reader.get_cluster_bars(
        cfg, repos["SiU6"], "SiU6", old, old + timedelta(minutes=10), "5m", T
    )
    assert (bar["secid"], bar["uid"]) == ("SiU6", UID_U6)


# --------------------------------------------------------------------------- #
# G-4, G-5: поток cluster.bars из хранилищ
# --------------------------------------------------------------------------- #
def test_stream_names_rules(tmp_path: Path) -> None:
    """SPEC-0019 G-4, G-5: актив с хранилищами — только хранилища; contracts: 0 —
    непрерывный; preliminary — окно содержит сегодня; final — ещё и окно, кончившееся
    в пределах final_horizon_days; фильтр bars.stream.instruments — по id актива."""
    br_none = replace(BR, contracts=0)
    cfg = replace(
        make_config(tmp_path, [SBER, SI, br_none]),
        bars=BarsConfig(stream=BarsStreamConfig(enabled=True, final_horizon_days=3)),
    )
    today = date(2026, 9, 19)
    storages = [SIU6, SIZ6, SIH7, storage("SiM7", date(2026, 12, 18), date(2027, 6, 17))]
    prelim, final = stream_names(cfg, storages, today)
    assert prelim == ["SBER", "SiZ6", "SiH7", "BR_CONTINUOUS"]
    assert final == ["SBER", "SiU6", "SiZ6", "SiH7", "BR_CONTINUOUS"]  # SiU6: 17.09 ≥ 16.09
    _prelim, final = stream_names(cfg, storages, date(2026, 9, 21))
    assert "SiU6" not in final  # окно кончилось раньше горизонта
    # Хранилища ещё не определены (сбой справочника, G-8): непрерывного Si всё равно нет.
    prelim, final = stream_names(cfg, [], today)
    assert prelim == final == ["SBER", "BR_CONTINUOUS"]
    only = replace(cfg, bars=BarsConfig(stream=BarsStreamConfig(instruments=("Si",))))
    assert stream_names(only, storages, today)[0] == ["SiZ6", "SiH7"]


class StorageHarness(Harness):
    """Поток баров с хранилищами контрактов Si (общий словарь repos, как в amain)."""

    def __init__(self, cfg: AppConfig, now: datetime, storages: list[Instrument]) -> None:
        super().__init__(cfg, now)
        for instrument in storages:
            repo = MarketDataRepository(cfg.storage_root, instrument)
            repo.count_hot()
            self.repos[instrument.storage_name] = repo
        self.stream.set_storages(storages)


def stream_cfg(tmp_path: Path) -> AppConfig:
    return replace(
        make_config(tmp_path, [SI]),
        bars=BarsConfig(timeframes=("5m",), stream=BarsStreamConfig(enabled=True)),
    )


async def test_stream_contracts_replace_continuous(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """SPEC-0019 A-4 (G-4): актив с хранилищами — записи только хранилищ, ни одной
    Si_CONTINUOUS; на uid не больше одной записи ревизии; contracts: 0 — непрерывный."""
    cfg = stream_cfg(tmp_path)
    h = StorageHarness(cfg, T - timedelta(minutes=1), [SIZ6, SIH7])
    h.at(T - timedelta(minutes=1))
    with caplog.at_level(logging.INFO):
        assert await h.run() == []
    assert "BARS_STREAM_INSTRUMENTS: 2 (хранилища контрактов 2" in caplog.text
    h.repos["Si_CONTINUOUS"].save_active_contract(
        DAY.isoformat(), "SiZ6", "nearest", None, T.isoformat()
    )
    for name, uid in (("SiZ6", UID_Z6), ("SiH7", UID_H7)):
        h.repos[name].save_uid(name, uid, None, T.isoformat())
        h.repos["Si_CONTINUOUS"].save_uid(name, uid, None, T.isoformat())
        h.repos[name].insert_ticks(si_rows(T, name))
    h.repos["Si_CONTINUOUS"].insert_ticks(si_rows(T, "Si_CONTINUOUS"))
    h.at(T + timedelta(minutes=10, seconds=5))
    events = await h.run()
    assert {e["ticker"] for e in events} == {"SiZ6", "SiH7"}
    by_key = [(e["uid"], e["timeframe"], e["open_time"], e["revision"]) for e in events]
    assert len(by_key) == len(set(by_key)) == 4
    assert {e["uid"] for e in events if e["ticker"] == "SiZ6"} == {UID_Z6}
    assert all(e["secid"] == e["ticker"] for e in events)

    # contracts: 0 — непрерывный ряд, как в SPEC-0018.
    plain = replace(stream_cfg(tmp_path / "plain"), instruments=[replace(SI, contracts=0)])
    p = StorageHarness(plain, T - timedelta(minutes=1), [])
    p.at(T - timedelta(minutes=1))
    await p.run()
    p.repos["Si_CONTINUOUS"].save_active_contract(
        DAY.isoformat(), "SiZ6", "nearest", None, T.isoformat()
    )
    p.repos["Si_CONTINUOUS"].insert_ticks(si_rows(T, "Si_CONTINUOUS"))
    p.at(T + timedelta(minutes=10, seconds=5))
    assert {e["ticker"] for e in await p.run()} == {"Si_CONTINUOUS"}


async def test_stream_storage_window(tmp_path: Path) -> None:
    """SPEC-0019 A-5 (G-5): preliminary — только хранилища в окне (вышедшее из окна не
    строит preliminary, даже с водяным знаком); final — ещё и вышедшие из окна в пределах
    горизонта; новое хранилище — курсоры на текущий бар, история не переигрывается."""
    cfg = stream_cfg(tmp_path)
    ended = storage("SiV6", date(2026, 7, 1), DAY - timedelta(days=1))
    h = StorageHarness(cfg, T - timedelta(minutes=1), [SIZ6, ended])
    h.at(T - timedelta(minutes=1))
    await h.run()
    for name in ("SiZ6", "SiV6"):
        h.repos[name].insert_ticks(si_rows(T, name))
    h.at(T + timedelta(minutes=10, seconds=5))
    events = await h.run()
    assert {(e["ticker"], e["revision"]) for e in events} == {("SiZ6", "preliminary")}
    for name in ("SiZ6", "SiV6"):
        h.repos[name].set_meta("recon_verified_until", (T + timedelta(minutes=10)).isoformat())
    h.at(T + timedelta(minutes=21))
    finals = [e for e in await h.run() if e["revision"] == "final"]
    assert sorted((e["ticker"], e["open_time"]) for e in finals) == [
        (name, cb.iso(T + timedelta(minutes=m))) for name in ("SiV6", "SiZ6") for m in (0, 5)
    ]

    # Новое хранилище (контракт вошёл в окно): курсоры на текущий бар, без истории.
    h.repos["SiH7"] = MarketDataRepository(cfg.storage_root, SIH7)
    h.repos["SiH7"].insert_ticks(si_rows(T, "SiH7"))
    h.stream.set_storages([SIZ6, ended, SIH7])
    h.at(T + timedelta(minutes=22))
    assert not [e for e in await h.run() if e["ticker"] == "SiH7"]
    assert h.bars.get_meta("prelim:SiH7:5m") == cb.iso(T + timedelta(minutes=20))
    assert keys([e for e in h.published() if e["ticker"] == "SiZ6"]) == keys(
        [e for e in events if e["ticker"] == "SiZ6"]
    ) + [("5m", cb.iso(T), "final"), ("5m", cb.iso(T + timedelta(minutes=5)), "final")]


# --------------------------------------------------------------------------- #
# G-8: повтор определения хранилищ
# --------------------------------------------------------------------------- #
async def test_storages_retry_after_startup_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """SPEC-0019 A-8 (G-8): справочник не ответил при запуске — стрим открывается без
    хранилищ (не ждёт), CONTRACT_WINDOW_RETRY; повтор в фоне подключает хранилища к хабу
    (с переразрешением FIGI), к API и к потоку баров."""
    hub_sets: list[list[str]] = []
    reconnects: list[bool] = []
    hub_started = asyncio.Event()

    class FakeHub:
        tickers: dict[str, str] = {}

        def __init__(self, *_: Any, **__: Any) -> None:
            pass

        async def run(self) -> None:
            hub_started.set()
            await asyncio.Event().wait()

        async def shutdown(self) -> None:
            pass

        def request_reconnect(self, resolve: bool = False) -> None:
            reconnects.append(resolve)

        def set_collectors(self, collectors: Any) -> None:
            hub_sets.append(sorted(c.instrument.storage_name for c in collectors))

    async def idle(*_: Any, **__: Any) -> None:
        await asyncio.Event().wait()

    calls: list[str] = []
    today = datetime.now(UTC).date()  # окна хранилищ считаются от сегодня
    near, far = today + timedelta(days=7), today + timedelta(days=98)
    futures = {
        "SiZ6": FuturesMeta("SiZ6", "SPBFUT", near + timedelta(days=1), "F1", near, UID_Z6),
        "SiH7": FuturesMeta("SiH7", "SPBFUT", far + timedelta(days=1), "F2", far, UID_H7),
    }

    async def flaky_futures(_config: AppConfig) -> dict[str, FuturesMeta]:
        calls.append("fetch")
        if len(calls) == 1:
            assert not hub_started.is_set()  # запрос при запуске — до стрима
            raise ConnectionError("справочник недоступен")
        assert hub_started.is_set()  # стрим открыт без хранилищ, не ждал повтора
        return futures

    api_storages: list[list[str]] = []
    stream_storages: list[list[str]] = []
    real_api_set = main_mod.api_mod.ReadApi.set_storages
    real_stream_set = bs.BarStream.set_storages

    def api_set(self: Any, storages: Any, repos: Any) -> None:
        api_storages.append(sorted(i.storage_name for i in storages))
        real_api_set(self, storages, repos)

    def stream_set(self: Any, storages: Any) -> None:
        stream_storages.append(sorted(i.storage_name for i in storages))
        real_stream_set(self, storages)

    monkeypatch.setattr(main_mod, "StreamHub", FakeHub)
    monkeypatch.setattr(main_mod, "make_connection_factory", lambda _c, _r=None: None)
    monkeypatch.setattr(main_mod, "run_maintenance", idle)
    monkeypatch.setattr(main_mod, "startup_maintenance", idle)
    monkeypatch.setattr(main_mod, "run_scheduler", idle)
    monkeypatch.setattr(main_mod, "run_dealer_cleanup", idle)
    monkeypatch.setattr(main_mod, "fetch_all_futures", flaky_futures)
    monkeypatch.setattr(main_mod, "STORAGES_RETRY_SEC", 0.05)
    monkeypatch.setattr(main_mod.api_mod.ReadApi, "set_storages", api_set)
    monkeypatch.setattr(bs.BarStream, "set_storages", stream_set)
    monkeypatch.setattr(bs, "redis_client", lambda _c: FakeRedis([T]))
    monkeypatch.setattr(bs, "PASS_INTERVAL_SEC", 0.05)
    monkeypatch.setenv(main_mod.api_mod.TOKEN_ENV, "dummy-api-key-for-tests")

    cfg = replace(
        make_config(tmp_path, [SI]),
        iss=IssConfig(enabled=False),
        batch=BatchConfig(flush_interval_sec=0.05),
        bars=BarsConfig(stream=BarsStreamConfig(enabled=True)),
        api=replace(make_config(tmp_path).api, enabled=True, port=_free_port()),
    )
    # Первый день непрерывного ряда — от него окна хранилищ.
    MarketDataRepository(cfg.storage_root, SI).insert_ticks(
        si_rows(datetime.now(UTC) - timedelta(days=1), "Si_CONTINUOUS")
    )
    with caplog.at_level(logging.INFO), pytest.raises(TimeoutError):
        await asyncio.wait_for(main_mod.amain(cfg), timeout=1.0)

    assert calls == ["fetch", "fetch"]
    assert "CONTRACT_WINDOW_RETRY" in caplog.text
    assert hub_sets[0] == ["Si_CONTINUOUS"]  # старт: без хранилищ
    assert hub_sets[-1] == ["SiH7", "SiZ6", "Si_CONTINUOUS"]
    assert reconnects == [True]
    assert api_storages[0] == [] and api_storages[-1] == ["SiH7", "SiZ6"]
    assert stream_storages[0] == [] and stream_storages[-1] == ["SiH7", "SiZ6"]
    # G-6: uid контрактов — и в их хранилищах.
    assert MarketDataRepository(cfg.storage_root, SIZ6).uids() == {"SiZ6": UID_Z6}


def _free_port() -> int:
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
