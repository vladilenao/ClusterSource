"""SPEC-0016: REST API только для чтения (лента событий, качество, свечи, footprint)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import socket
import time
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
import yaml
from aiohttp.test_utils import TestClient, TestServer
from conftest import make_config
from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012
from test_signals import SBER, SI, T0, candidate, make_engine

from cluster_source import api as api_mod
from cluster_source import reader
from cluster_source.api import ReadApi, start_api
from cluster_source.config import (
    ApiConfig,
    AppConfig,
    BarsConfig,
    Instrument,
    InstrumentType,
    SignalsConfig,
)
from cluster_source.database import MarketDataRepository, SignalRepository

UTC = UTC
#: Фиктивный ключ — только для тестов (SPEC-0016 G-5).
KEY = "dummy-api-key-for-tests"
AUTH = {"Authorization": f"Bearer {KEY}"}
ROOT = Path(__file__).resolve().parents[1]
OPENAPI = ROOT / "docs/contracts/openapi/cluster-source-read.openapi.yaml"
ASYNCAPI = ROOT / "docs/contracts/asyncapi/cluster-source-events.asyncapi.yaml"
#: Вторник 13.10, 10:31 МСК (как в test_signals).
DAY = T0.replace(hour=0, minute=0, second=0, microsecond=0)


def _validator(name: str) -> Draft202012Validator:
    registry: Registry[Any] = Registry().with_resources(
        [
            (OPENAPI.as_uri(), Resource.from_contents(yaml.safe_load(OPENAPI.read_text("utf-8")),
                                                      default_specification=DRAFT202012)),
            (ASYNCAPI.as_uri(), Resource.from_contents(yaml.safe_load(ASYNCAPI.read_text("utf-8")),
                                                       default_specification=DRAFT202012)),
        ]
    )  # fmt: skip
    return Draft202012Validator(
        {"$ref": f"{OPENAPI.as_uri()}#/components/schemas/{name}"},
        registry=registry,
        format_checker=FormatChecker(),
    )


def check(body: dict[str, Any], schema: str) -> dict[str, Any]:
    """SPEC-0016 A-12: ответ соответствует OpenAPI-контракту."""
    errors = list(_validator(schema).iter_errors(body))
    assert not errors, [e.message for e in errors[:3]]
    return body


def tick_row(moment: datetime, price: float, volume: int, direction: str,
             name: str = "SBER") -> dict[str, object]:  # fmt: skip
    return {
        "ticker": name,
        "timestamp": moment,
        "price": price,
        "volume": volume,
        "direction": direction,
        "trade_id": f"s{moment.timestamp()}_{price}_{volume}",
    }


@pytest.fixture
def cfg(tmp_path: Path) -> AppConfig:
    config = make_config(tmp_path, [SBER, SI])
    return replace(
        config,
        signals=SignalsConfig(enabled=True),
        api=ApiConfig(enabled=True),
        bars=BarsConfig(timeframes=("5m", "1h")),
    )


class Env:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.now = [T0 + timedelta(hours=1)]
        self.engine, self.repos, self.signal_repo = make_engine(cfg, self.now)
        for repo in self.repos.values():  # базы создаёт коллектор при старте
            repo.count_hot()
        self.status: dict[str, str | None] = {"SBER": None, "Si_CONTINUOUS": "baseline_short"}
        self.api = ReadApi(
            cfg,
            self.repos,
            self.signal_repo,
            lambda n: self.status.get(n),
            KEY,
            now=lambda: self.now[0],
        )


@pytest.fixture
async def env(cfg: AppConfig) -> AsyncIterator[tuple[Env, TestClient[Any, Any]]]:
    state = Env(cfg)
    client: TestClient[Any, Any] = TestClient(TestServer(state.api.app()))
    await client.start_server()
    try:
        yield state, client
    finally:
        await client.close()


async def get(client: TestClient[Any, Any], path: str, **params: Any) -> tuple[int, Any]:
    resp = await client.get(path, params=params, headers=AUTH)
    text = await resp.text()
    ctype = resp.headers.get("Content-Type", "")
    return resp.status, json.loads(text) if "json" in ctype else text


async def seed_signals(env: Env) -> list[str]:
    """Сигналы всех статусов: CONFIRMED, REVOKED(gap), PENDING, SUPPRESSED, Si PENDING."""
    engine = env.engine
    moments = [T0 + timedelta(minutes=10 * i, seconds=5) for i in range(4)]
    for moment in moments[:3]:
        await engine.emit("SBER", candidate(moment))
    paused = moments[3].replace(second=0)
    engine._paused["SBER"] = (paused, paused + timedelta(minutes=2))
    await engine.emit("SBER", candidate(moments[3]))
    await engine.emit("Si_CONTINUOUS", candidate(T0 + timedelta(minutes=5, seconds=7)))
    rows = env.signal_repo.read_signals("2000-01-01", "2100-01-01", "SBER")
    ids = list(rows["signal_id"])
    first, second = (json.loads(rows.iloc[i]["event_json"]) for i in (0, 1))
    await engine._resolve(first, T0 + timedelta(minutes=20), "VERIFIED", None)
    await engine._resolve(second, T0 + timedelta(minutes=30), None, "gap")
    return ids


# --------------------------------------------------------------------------- #
# Доступ (G-5)
# --------------------------------------------------------------------------- #
async def test_api_requires_token(env: tuple[Env, Any]) -> None:
    """SPEC-0016 A-1 (G-5): без ключа и с неверным ключом — 401; с верным — 200."""
    _, client = env
    for headers in ({}, {"Authorization": "Bearer wrong"}, {"Authorization": f"Basic {KEY}"}):
        resp = await client.get("/api/v1/instruments", headers=headers)
        assert resp.status == 401
        assert resp.headers["Content-Type"].startswith("application/problem+json")
        assert (await resp.json())["code"] == "UNAUTHORIZED"
    resp = await client.get("/api/v1", headers=AUTH)
    assert resp.status == 200 and resp.headers["Content-Type"].startswith("application/hal+json")
    check(await resp.json(), "Root")
    contract = await client.get("/openapi.yaml")  # контракт — без ключа
    assert contract.status == 200 and "openapi: 3.1.0" in await contract.text()


async def test_api_rejects_foreign_host(env: tuple[Env, Any]) -> None:
    """SPEC-0016 A-1 (G-5): Host не loopback — 421 даже с верным ключом (DNS rebinding)."""
    _, client = env
    for host in ("evil.example", "evil.example:8103", "10.0.0.5"):
        resp = await client.get("/api/v1", headers={**AUTH, "Host": host})
        assert resp.status == 421
        assert (await resp.json())["code"] == "BAD_HOST"
    for host in ("localhost:8103", "[::1]:8103", "127.0.0.1"):
        assert (await client.get("/api/v1", headers={**AUTH, "Host": host})).status == 200


async def test_api_never_logs_token(
    env: tuple[Env, Any], caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SPEC-0016 A-1 (G-5): ключ (верный и неверный) не попадает ни в лог, ни в ответы,
    в том числе при ошибке обработчика."""
    _, client = env
    caplog.set_level(logging.DEBUG)
    bodies = [await (await client.get("/api/v1/instruments", headers=AUTH)).text()]
    bodies.append(
        await (await client.get("/api/v1", headers={"Authorization": "Bearer x" + KEY})).text()
    )

    def boom(*_a: Any, **_k: Any) -> Any:
        raise RuntimeError("сбой чтения")

    monkeypatch.setattr(reader, "get_data_state", boom)
    resp = await client.get("/api/v1/instruments", headers=AUTH)
    assert resp.status == 500
    body = await resp.json()
    assert body["code"] == "INTERNAL" and "Traceback" not in json.dumps(body)
    bodies.append(json.dumps(body))
    assert "API_ERROR" in caplog.text
    assert KEY not in caplog.text
    assert all(KEY not in b for b in bodies)


async def test_api_disabled_without_token(
    cfg: AppConfig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """SPEC-0016 A-2 (G-5): без ключа в окружении сервер не стартует; выключен — молча."""
    monkeypatch.delenv(api_mod.TOKEN_ENV, raising=False)
    caplog.set_level(logging.INFO)
    repos = {i.storage_name: MarketDataRepository(cfg.storage_root, i) for i in cfg.instruments}
    assert await start_api(cfg, repos, None, lambda _n: None) is None
    assert "API_DISABLED" in caplog.text
    off = replace(cfg, api=ApiConfig(enabled=False))
    monkeypatch.setenv(api_mod.TOKEN_ENV, KEY)
    caplog.clear()
    assert await start_api(off, repos, None, lambda _n: None) is None
    assert "API_" not in caplog.text


async def test_api_port_busy_keeps_collecting(
    cfg: AppConfig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """SPEC-0016 A-2 (G-2): порт занят — API_FAILED и None, без исключения; свободный порт —
    API_LISTEN только на 127.0.0.1; ключ в лог не попадает."""
    monkeypatch.setenv(api_mod.TOKEN_ENV, KEY)
    caplog.set_level(logging.INFO)
    repos = {i.storage_name: MarketDataRepository(cfg.storage_root, i) for i in cfg.instruments}
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        port = busy.getsockname()[1]
        conf = replace(cfg, api=ApiConfig(enabled=True, port=port))
        assert await start_api(conf, repos, None, lambda _n: None) is None
    assert "API_FAILED" in caplog.text
    server = await start_api(conf, repos, None, lambda _n: None)
    assert server is not None
    try:
        assert f"API_LISTEN 127.0.0.1:{port}" in caplog.text
        reader_, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(f"GET /api/v1 HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {KEY}"
                     "\r\nConnection: close\r\n\r\n".encode())  # fmt: skip
        status_line = await reader_.readline()
        writer.close()
        assert b" 200 " in status_line
    finally:
        await server.stop()
    assert KEY not in caplog.text


# --------------------------------------------------------------------------- #
# Только чтение (G-1)
# --------------------------------------------------------------------------- #
def _digest(root: Path) -> dict[str, str]:
    return {
        str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file() and p.suffix in (".sqlite3", ".parquet")
    }


async def test_api_read_only(env: tuple[Env, Any], tmp_path: Path) -> None:
    """SPEC-0016 A-3 (G-1): только GET/HEAD; после всех запросов хранилища не изменились;
    базу сигналов, которой нет, API не создаёт."""
    state, client = env
    await seed_signals(state)
    repo = state.repos["SBER"]
    repo.insert_ticks([tick_row(T0, 300.0, 5, "BUY")])
    before = _digest(state.cfg.storage_root)
    for method in ("POST", "PUT", "PATCH", "DELETE"):
        resp = await client.request(method, "/api/v1/events", headers=AUTH)
        assert resp.status == 405
        assert (await resp.json())["code"] == "METHOD_NOT_ALLOWED"
    assert (await client.head("/api/v1/instruments", headers=AUTH)).status == 200
    window = {
        "from": (T0 - timedelta(hours=1)).isoformat(),
        "to": (T0 + timedelta(hours=1)).isoformat(),
    }
    for path, params in (
        ("/api/v1/instruments", {}),
        ("/api/v1/events", window),
        ("/api/v1/quality", window),
        ("/api/v1/candles", {"instrument": "SBER", "tf": "1m", **window}),
        ("/api/v1/footprint", {"instrument": "SBER", "from": T0.replace(second=0).isoformat()}),
    ):
        status, _ = await get(client, path, **params)
        assert status == 200, path
    assert _digest(state.cfg.storage_root) == before

    empty_cfg = make_config(tmp_path / "other", [SBER])
    empty_repos = {"SBER": MarketDataRepository(empty_cfg.storage_root, SBER)}
    signals_db = empty_cfg.storage_root / "_sqlite" / "_signals.sqlite3"
    api = ReadApi(empty_cfg, empty_repos, SignalRepository(empty_cfg.storage_root),
                  lambda _n: None, KEY)  # fmt: skip
    bar = {"instrument": "SBER", "from": T0.replace(second=0).isoformat()}
    async with TestClient(TestServer(api.app())) as other:
        status, body = await get(other, "/api/v1/events")
        assert status == 200 and body["events"] == [] and body["counts"]["confirmed"] == 0
        _, inst = await get(other, "/api/v1/instruments")
        assert check(inst, "InstrumentList")["instruments"][0]["data_state"]["state"] == "UNKNOWN"
        _, qual = await get(other, "/api/v1/quality")
        assert check(qual, "QualityList")["instruments"][0]["intervals"] == []
        _, bars = await get(other, "/api/v1/candles", instrument="SBER")
        assert check(bars, "Candles")["candles"] == []
        _, foot = await get(other, "/api/v1/footprint", **bar)
        assert check(foot, "Footprint")["levels"] == []
    assert not signals_db.exists()
    assert not (empty_cfg.storage_root / "_sqlite" / "SBER.sqlite3").exists()


# --------------------------------------------------------------------------- #
# /instruments
# --------------------------------------------------------------------------- #
async def test_api_instruments(env: tuple[Env, Any]) -> None:
    """SPEC-0016 A-4: контракт из решения ролла, состояние данных, окно норм, детекторы."""
    state, client = env
    sber, si = state.repos["SBER"], state.repos["Si_CONTINUOUS"]
    for i in range(6):
        sber.set_day_verdict(f"2026-10-0{i + 1}", "FINAL", (1, 1.0), (1, 1.0), "iss_totals", "")
    sber.set_day_verdict("2026-10-07", "ARCHIVE_CONSISTENT", (1, 1.0), (1, 1.0), "iss_totals", "")
    sber.save_quality([], [("2026-10-13T08:00:00.000000+00:00", "DEGRADED", "stream_silence")])
    sber.insert_ticks([tick_row(T0, 300.0, 5, "BUY")])
    si.save_active_contract(T0.date().isoformat(), "SiZ6", "nearest", None, T0.isoformat())

    status, body = await get(client, "/api/v1/instruments")
    assert status == 200
    check(body, "InstrumentList")
    rows = {r["instrument"]: r for r in body["instruments"]}
    assert set(rows) == {"SBER", "Si_CONTINUOUS"}
    s = rows["SBER"]
    assert (s["secid"], s["contract"], s["lot_size"]) == ("SBER", None, 10)
    assert s["data_state"] == {"state": "DEGRADED", "reasons": ["stream_silence"],
                               "since": "2026-10-13T08:00:00.000000Z"}  # fmt: skip
    assert s["baseline"] == {"days": 7, "final": 6, "archive": 1, "quality": "mixed", "min_days": 5}
    assert s["detectors"] == {"enabled": True, "reason": None}
    assert s["last_trade_at"] == "2026-10-13T07:31:00.000000Z"
    f = rows["Si_CONTINUOUS"]
    assert f["secid"] == "SiZ6"
    assert f["contract"] == {"day": "2026-10-13", "reason": "nearest"}
    assert f["data_state"]["state"] == "UNKNOWN"
    assert f["baseline"]["quality"] == "empty"
    assert f["detectors"] == {"enabled": False, "reason": "baseline_short"}

    # Окно норм кэшируется до ночного обслуживания, состояние данных — нет.
    sber.set_day_verdict("2026-10-08", "FINAL", (1, 1.0), (1, 1.0), "iss_totals", "")
    sber.save_quality([], [("2026-10-13T08:05:00.000000+00:00", "OK", "")])
    _, body = await get(client, "/api/v1/instruments")
    s = {r["instrument"]: r for r in body["instruments"]}["SBER"]
    assert s["baseline"]["days"] == 7 and s["data_state"]["state"] == "OK"
    state.api.invalidate_baseline()
    _, body = await get(client, "/api/v1/instruments")
    assert {r["instrument"]: r for r in body["instruments"]}["SBER"]["baseline"]["days"] == 8


def test_engine_detector_status(cfg: AppConfig) -> None:
    """SPEC-0016 A-4: состояние детекторов из памяти движка."""
    engine, _repos, _signal_repo = make_engine(cfg, [T0])
    assert engine.detector_status("SBER") is None  # нормы есть
    engine._norms.pop("SBER")
    assert engine.detector_status("SBER") == "norms_pending"
    engine._off_reason["SBER"] = "baseline_short"
    assert engine.detector_status("SBER") == "baseline_short"
    assert engine.detector_status("GAZP") == "signals_disabled"


# --------------------------------------------------------------------------- #
# /events (G-4)
# --------------------------------------------------------------------------- #
async def test_api_events_filters(env: tuple[Env, Any]) -> None:
    """SPEC-0016 A-5 (G-4): фильтры, статусы и причины как в signals, payload без изменений,
    счётчики по окну; ошибки параметров."""
    state, client = env
    await seed_signals(state)
    window = {"from": DAY.isoformat(), "to": (DAY + timedelta(days=1)).isoformat()}
    status, body = await get(client, "/api/v1/events", **window)
    assert status == 200
    check(body, "EventList")
    assert len(body["events"]) == 5
    assert body["counts"] == {"pending": 2, "confirmed": 1, "revoked": {"gap": 1},
                              "suppressed": {"signals_paused": 1}}  # fmt: skip
    ends = [e["window"]["to"] for e in body["events"]]
    assert ends == sorted(ends, reverse=True)  # новые сверху

    stored = state.signal_repo.read_signals("2000-01-01", "2100-01-01")
    by_id = {r["signal_id"]: r for r in stored.to_dict("records")}
    for item in body["events"]:
        row = by_id[item["signal_id"]]
        event = json.loads(row["event_json"])
        assert item["status"] == row["status"]
        assert item["outcome"] == (None if pd.isna(row["outcome"]) else row["outcome"])
        assert item["reason"] == (None if pd.isna(row["reason"]) else row["reason"])
        assert item["payload"] == event["payload"] and item["secid"] == event["secid"]
        assert item["timestamp"] == event["timestamp"]

    _, body = await get(client, "/api/v1/events", status="revoked", **window)
    assert [(e["status"], e["reason"]) for e in body["events"]] == [("REVOKED", "gap")]
    assert body["counts"]["revoked"] == {"gap": 1} and body["counts"]["confirmed"] == 0
    _, body = await get(client, "/api/v1/events", status="SUPPRESSED,confirmed", **window)
    assert sorted(e["status"] for e in body["events"]) == ["CONFIRMED", "SUPPRESSED"]
    _, body = await get(client, "/api/v1/events", instrument="Si_CONTINUOUS", **window)
    assert [e["secid"] for e in body["events"]] == ["SiZ6"]
    _, body = await get(client, "/api/v1/events", secid="SiZ6", **window)
    assert [e["instrument"] for e in body["events"]] == ["Si_CONTINUOUS"]
    _, body = await get(client, "/api/v1/events", type="volume_spike", **window)
    assert body["events"] == []

    event = next(e for e in (await get(client, "/api/v1/events", **window))[1]["events"]
                 if e["status"] == "CONFIRMED")  # fmt: skip
    assert "footprint" in event["_links"] and "minutes=1" in event["_links"]["footprint"]["href"]

    for params, code in (
        ({"type": "sweep"}, "BAD_PARAMS"),
        ({"status": "lost"}, "BAD_PARAMS"),
        ({"from": "вчера"}, "BAD_PARAMS"),
        ({"cursor": "!!!"}, "BAD_PARAMS"),
        ({"limit": "0"}, "BAD_PARAMS"),
        ({"from": "2026-09-01T00:00:00Z", "to": "2026-10-13T00:00:00Z"}, "WINDOW_TOO_LARGE"),
    ):
        status, err = await get(client, "/api/v1/events", **params)
        assert (status, err["code"]) == (400, code), params
    status, err = await get(client, "/api/v1/events", instrument="GAZP")
    assert (status, err["code"]) == (404, "UNKNOWN_INSTRUMENT")


async def test_api_events_pagination(env: tuple[Env, Any]) -> None:
    """SPEC-0016 A-5: курсор по (window_to, signal_id) — без пропусков и дублей,
    новые события не сдвигают страницы."""
    state, client = env
    await seed_signals(state)
    window = {"from": DAY.isoformat(), "to": (DAY + timedelta(days=1)).isoformat()}
    _, full = await get(client, "/api/v1/events", **window)
    expected = [e["signal_id"] for e in full["events"]]

    seen: list[str] = []
    status, page = await get(client, "/api/v1/events", limit=2, **window)
    assert status == 200 and len(page["events"]) == 2
    assert page["counts"] == full["counts"]
    await state.engine.emit("SBER", candidate(T0 + timedelta(hours=2, seconds=5)))  # новое
    while True:
        seen.extend(e["signal_id"] for e in page["events"])
        nxt = page["_links"].get("next")
        if nxt is None:
            break
        resp = await client.get(nxt["href"], headers=AUTH)
        page = await resp.json()
    assert seen == expected


# --------------------------------------------------------------------------- #
# /quality
# --------------------------------------------------------------------------- #
async def test_api_quality_intervals(env: tuple[Env, Any]) -> None:
    """SPEC-0016 A-6: интервалы с состоянием на начало окна, склейка минут по причинам,
    отрезки GAP / REPAIRED и verified_until."""
    state, client = env
    repo = state.repos["SBER"]
    t = T0.replace(second=0)
    m = [(t + timedelta(minutes=i)).isoformat() for i in range(60)]
    repo.save_quality(
        [(m[0], "stream_gap"), (m[1], "stream_gap"), (m[1], "latency"), (m[2], "latency"),
         (m[3], "latency"), (m[10], "contract_roll")],
        [((t - timedelta(minutes=30)).isoformat(), "DEGRADED", "stream_gap"),
         ((t + timedelta(minutes=5)).isoformat(), "OK", ""),
         ((t + timedelta(minutes=20)).isoformat(), "DEGRADED", "stream_silence")],
    )  # fmt: skip
    repo.save_minute_verdicts(
        [(m[30], "GAP", 5, 7, 0, ""), (m[31], "GAP", 5, 7, 0, ""), (m[33], "GAP", 1, 2, 0, ""),
         (m[40], "REPAIRED", 3, 4, 1, ""), (m[41], "VERIFIED", 3, 3, 0, "")]
    )  # fmt: skip
    repo.set_meta("recon_verified_until", m[45])

    status, body = await get(client, "/api/v1/quality", instrument="SBER",
                             **{"from": m[0], "to": m[59]})  # fmt: skip
    assert status == 200
    check(body, "QualityList")
    (sber,) = body["instruments"]
    z = [reader.parse_utc(x) for x in m]
    iso = api_mod.iso
    assert sber["intervals"] == [
        {"from": iso(t - timedelta(minutes=30)), "to": iso(z[5]), "reasons": ["stream_gap"]},
        {"from": iso(z[20]), "to": None, "reasons": ["stream_silence"]},
    ]
    assert sber["marked"] == [
        {"from": iso(z[0]), "to": iso(z[1]), "reasons": ["stream_gap"]},
        {"from": iso(z[1]), "to": iso(z[2]), "reasons": ["latency", "stream_gap"]},
        {"from": iso(z[2]), "to": iso(z[4]), "reasons": ["latency"]},
        {"from": iso(z[10]), "to": iso(z[11]), "reasons": ["contract_roll"]},
    ]
    assert sber["verdicts"] == {
        "verified_until": iso(z[45]),
        "gap": [{"from": iso(z[30]), "to": iso(z[32])}, {"from": iso(z[33]), "to": iso(z[34])}],
        "repaired": [{"from": iso(z[40]), "to": iso(z[41])}],
    }
    # Окно после закрытого интервала: состояние на начало — по последнему переходу до него.
    _, body = await get(client, "/api/v1/quality", instrument="SBER",
                        **{"from": m[6], "to": m[15]})  # fmt: skip
    assert body["instruments"][0]["intervals"] == []
    _, body = await get(client, "/api/v1/quality", instrument="SBER",
                        **{"from": m[25], "to": m[26]})  # fmt: skip
    assert body["instruments"][0]["intervals"][0]["to"] is None
    _, body = await get(client, "/api/v1/quality")  # по умолчанию — все, с начала суток МСК
    assert {r["instrument"] for r in body["instruments"]} == {"SBER", "Si_CONTINUOUS"}
    assert body["window"]["from"] == "2026-10-12T21:00:00.000000Z"


# --------------------------------------------------------------------------- #
# Хранилища контрактов (SPEC-0019)
# --------------------------------------------------------------------------- #
SIH7 = Instrument(
    id="SiH7",
    type=InstrumentType.FUTURES_CONTRACT,
    tick_size=1,
    lot_size=1,
    underlying="Si",
    window=(date(2026, 9, 18), date(2027, 3, 18)),
)
UID_H7 = "8d3b4a3e-63c5-4e2b-9d7c-1f0a6c2e9b11"


def with_storage(state: Env) -> MarketDataRepository:
    """Хранилище SiH7, как его подключает amain (SPEC-0019 G-1)."""
    repo = MarketDataRepository(state.cfg.storage_root, SIH7)
    repo.count_hot()  # базу создаёт коллектор
    state.api.set_storages([SIH7], {**state.repos, "SiH7": repo})
    return repo


async def test_api_instruments_kind(env: tuple[Env, Any]) -> None:
    """SPEC-0019 A-7 (G-7): по умолчанию — прежний список config.yaml; kind=contracts —
    хранилища контрактов с underlying и window; kind=all — все; неверный kind — 400;
    ответ по схеме 1.2.0."""
    state, client = env
    with_storage(state)
    _, body = await get(client, "/api/v1/instruments")
    assert {r["instrument"] for r in check(body, "InstrumentList")["instruments"]} == {
        "SBER", "Si_CONTINUOUS"}  # fmt: skip
    status, body = await get(client, "/api/v1/instruments", kind="contracts")
    assert status == 200
    (row,) = check(body, "InstrumentList")["instruments"]
    assert (row["instrument"], row["id"], row["type"], row["secid"], row["contract"]) == (
        "SiH7", "SiH7", "futures_contract", "SiH7", None)  # fmt: skip
    assert row["underlying"] == "Si"
    assert row["window"] == {"from": "2026-09-18", "to": "2027-03-18"}
    assert row["detectors"] == {"enabled": False, "reason": "contract_storage"}
    assert row["baseline"]["quality"] == "empty"
    assert row["_links"]["bars"]["href"] == "/api/v1/bars?instrument=SiH7&tf=5m"
    _, body = await get(client, "/api/v1/instruments", kind="all")
    rows = {r["instrument"]: r for r in check(body, "InstrumentList")["instruments"]}
    assert set(rows) == {"SBER", "Si_CONTINUOUS", "SiH7"}
    assert (rows["SBER"]["underlying"], rows["SBER"]["window"]) == (None, None)
    status, problem = await get(client, "/api/v1/instruments", kind="futures")
    assert (status, problem["code"]) == (400, "BAD_PARAMS")
    _, root = await get(client, "/api/v1")
    assert root["version"] == yaml.safe_load(OPENAPI.read_text("utf-8"))["info"]["version"]


async def test_api_instruments_data_from(env: tuple[Env, Any]) -> None:
    """SPEC-0019 A-7 (G-7, Т-3): data_from — первый UTC-день со сделками (Parquet или
    SQLite); нет данных — null."""
    state, client = env
    seed_ticks(state.repos["SBER"])  # 12.10 в Parquet, 13.10 в SQLite
    storage = with_storage(state)
    storage.insert_ticks([tick_row(T0 - timedelta(days=3), 80000.0, 1, "BUY", "SiH7"),
                          tick_row(T0, 80001.0, 1, "SELL", "SiH7")])  # fmt: skip
    _, body = await get(client, "/api/v1/instruments", kind="all")
    rows = {r["instrument"]: r for r in check(body, "InstrumentList")["instruments"]}
    assert rows["SBER"]["data_from"] == "2026-10-12"
    assert rows["Si_CONTINUOUS"]["data_from"] is None
    assert rows["SiH7"]["data_from"] == "2026-10-10"
    assert storage.first_day() == "2026-10-10"


async def test_api_bars_contract_storage(env: tuple[Env, Any]) -> None:
    """SPEC-0019 A-1 (G-1, G-2): /bars?instrument=SiH7 — бары хранилища контракта:
    instrument = secid = SiH7, uid контракта, шаг уровней актива; свечи, footprint и
    качество по тому же ключу; неизвестный ключ — 404."""
    state, client = env
    cfg = replace(
        state.cfg,
        bars=replace(state.cfg.bars, level_step_ticks_by_instrument={"Si": 5}),
    )
    state.api = ReadApi(cfg, state.repos, state.signal_repo, lambda _n: None, KEY,
                        now=lambda: state.now[0])  # fmt: skip
    await client.close()
    client = TestClient(TestServer(state.api.app()))
    await client.start_server()
    try:
        repo = with_storage(state)
        repo.save_uid("SiH7", UID_H7, "FUTSI0327000", T0.isoformat())
        t = T0.replace(minute=30, second=0)
        repo.insert_ticks(
            [
                tick_row(t, 80010.0, 2, "BUY", "SiH7"),
                tick_row(t + timedelta(seconds=10), 80000.0, 40, "SELL", "SiH7"),
                tick_row(t + timedelta(minutes=6), 80030.0, 5, "BUY", "SiH7"),
            ]
        )
        window = {"from": t.isoformat(), "to": (t + timedelta(minutes=10)).isoformat()}
        status, body = await get(client, "/api/v1/bars", instrument="SiH7", tf="5m", **window)
        assert status == 200
        check(body, "Bars")
        assert body["instrument"] == "SiH7" and body["classifier"]["level_step_ticks"] == 5
        first = body["bars"][0]
        assert (first["instrument"], first["secid"], first["uid"]) == ("SiH7", "SiH7", UID_H7)
        assert first["level_step"] == 5.0
        for path, params in (("/api/v1/candles", {"tf": "5m", **window}),
                             ("/api/v1/footprint", {"from": t.isoformat(), "minutes": 5}),
                             ("/api/v1/quality", {}),
                             ("/api/v1/events", {})):  # fmt: skip
            status, _ = await get(client, path, instrument="SiH7", **params)
            assert status == 200, path
        _, candles = await get(client, "/api/v1/candles", instrument="SiH7", tf="5m", **window)
        assert candles["contracts"][0]["secid"] == "SiH7"
        status, problem = await get(client, "/api/v1/bars", instrument="SiX9", **window)
        assert (status, problem["code"]) == (404, "UNKNOWN_INSTRUMENT")
        _, quality = await get(client, "/api/v1/quality")  # по умолчанию — config.yaml
        assert {q["instrument"] for q in quality["instruments"]} == {"SBER", "Si_CONTINUOUS"}
    finally:
        await client.close()


# --------------------------------------------------------------------------- #
# /candles, /footprint (G-3, G-6)
# --------------------------------------------------------------------------- #
def seed_ticks(repo: MarketDataRepository) -> None:
    """Сделки SBER 13.10 07:30–07:35 (горячие) и 12.10 (Parquet + устаревшая копия в SQLite)."""
    t = T0.replace(minute=30, second=0)
    repo.insert_ticks(
        [
            tick_row(t + timedelta(seconds=1), 300.004, 10, "BUY"),
            tick_row(t + timedelta(seconds=20), 300.5, 4, "SELL"),
            tick_row(t + timedelta(seconds=40), 299.8, 3, "UNKNOWN"),
            tick_row(t + timedelta(minutes=1, seconds=5), 300.1, 7, "SELL"),
            tick_row(t + timedelta(minutes=3, seconds=59), 300.2, 2, "BUY"),
            tick_row(t + timedelta(minutes=4, seconds=30), 300.0, 6, "BUY"),
            tick_row(t + timedelta(minutes=6), 301.0, 1, "BUY"),
        ]
    )
    old = t - timedelta(days=1)
    repo.insert_ticks([tick_row(old, 999.0, 99, "BUY")])  # в SQLite, но день уже в Parquet
    repo.write_parquet(
        old.strftime("%Y-%m-%d"),
        pd.DataFrame(
            [tick_row(old, 290.0, 5, "BUY"), tick_row(old + timedelta(seconds=1), 291.0, 5, "BUY")]
        ),
    )


def test_get_candles(cfg: AppConfig) -> None:
    """SPEC-0016 A-7 (G-6): OHLC и объёмы по тикам; Parquet дня важнее SQLite; сделки без
    стороны — в объёме, не в дельте; бары без сделок не возвращаются."""
    repo = MarketDataRepository(cfg.storage_root, SBER)
    seed_ticks(repo)
    t = T0.replace(minute=30, second=0)
    bars = reader.get_candles(cfg, repo, "SBER", t, t + timedelta(minutes=5), "1m")
    assert list(bars["timestamp"]) == [pd.Timestamp(t + timedelta(minutes=i)) for i in (0, 1, 3, 4)]
    first = bars.iloc[0]
    assert (first["open"], first["high"], first["low"], first["close"]) == (
        300.0,
        300.5,
        299.8,
        299.8,
    )
    assert (first["volume"], first["buy_volume"], first["sell_volume"], first["unknown_volume"],
            first["delta"], first["trades"]) == (17, 10, 4, 3, 6, 3)  # fmt: skip
    five = reader.get_candles(cfg, repo, "SBER", t, t + timedelta(minutes=10), "5m")
    assert list(five["volume"]) == [32, 1]
    old = t - timedelta(days=1)
    cold = reader.get_candles(cfg, repo, "SBER", old, old + timedelta(minutes=1), "1m")
    assert list(cold["volume"]) == [10] and cold.iloc[0]["high"] == 291.0  # не 999 из SQLite


async def test_api_candles_quality(env: tuple[Env, Any]) -> None:
    """SPEC-0016 A-7 (G-3): блок качества окна (источник и вердикт дня, DEGRADED, GAP,
    verified_until), контракт по дням ролла, ссылки."""
    state, client = env
    repo = state.repos["SBER"]
    seed_ticks(repo)
    t = T0.replace(minute=30, second=0)
    repo.set_day_verdict((t - timedelta(days=1)).strftime("%Y-%m-%d"), "FINAL", (2, 10.0),
                         (2, 10.0), "iss_totals", "")  # fmt: skip
    repo.save_quality([((t + timedelta(minutes=3)).isoformat(), "stream_silence")], [])
    repo.save_minute_verdicts([((t + timedelta(minutes=1)).isoformat(), "GAP", 1, 2, 0, "")])
    repo.set_meta("recon_verified_until", (t + timedelta(minutes=2)).isoformat())
    status, body = await get(client, "/api/v1/candles", instrument="SBER", tf="1m",
                             **{"from": (t - timedelta(days=1)).isoformat(),
                                "to": (t + timedelta(minutes=10)).isoformat()})  # fmt: skip
    assert status == 200
    check(body, "Candles")
    assert len(body["candles"]) == 6
    q = body["quality"]
    assert q["days"] == [
        {"day": "2026-10-12", "source": "parquet", "verdict": "FINAL"},
        {"day": "2026-10-13", "source": "sqlite", "verdict": None},
    ]
    assert q["marked"] == [{"from": api_mod.iso(t + timedelta(minutes=3)),
                            "to": api_mod.iso(t + timedelta(minutes=4)),
                            "reasons": ["stream_silence"]}]  # fmt: skip
    assert q["gap"] == [{"from": api_mod.iso(t + timedelta(minutes=1)),
                         "to": api_mod.iso(t + timedelta(minutes=2))}]  # fmt: skip
    assert q["verified_until"] == api_mod.iso(t + timedelta(minutes=2))
    assert body["contracts"] == [{"day": "2026-10-12", "secid": "SBER"},
                                 {"day": "2026-10-13", "secid": "SBER"}]  # fmt: skip
    assert {"self", "previous", "events"} <= set(body["_links"])

    si = state.repos["Si_CONTINUOUS"]
    for day, ticker in (("2026-10-12", "SiZ6"), ("2026-10-13", "SiH7")):
        si.save_active_contract(day, ticker, "volume", None, T0.isoformat())
    si.insert_ticks([tick_row(t - timedelta(days=1), 80000, 1, "BUY", "Si_CONTINUOUS"),
                     tick_row(t, 81000, 2, "SELL", "Si_CONTINUOUS")])  # fmt: skip
    _, body = await get(client, "/api/v1/candles", instrument="Si_CONTINUOUS", tf="1h",
                        **{"from": (t - timedelta(days=2)).isoformat(),
                           "to": (t + timedelta(hours=1)).isoformat()})  # fmt: skip
    check(body, "Candles")
    assert body["contracts"] == [{"day": "2026-10-12", "secid": "SiZ6"},
                                 {"day": "2026-10-13", "secid": "SiH7"}]  # fmt: skip
    status, err = await get(client, "/api/v1/candles", instrument="SBER", tf="2m")
    assert (status, err["code"]) == (400, "BAD_PARAMS")
    status, err = await get(client, "/api/v1/candles", tf="1m")
    assert (status, err["code"]) == (400, "BAD_PARAMS")


async def test_api_footprint_matches_candle(env: tuple[Env, Any]) -> None:
    """SPEC-0016 A-8 (G-6): бар целиком при from не по сетке минут; объём свечи того же
    окна = Σ уровней + unknown_volume; итоги и POC."""
    state, client = env
    repo = state.repos["SBER"]
    seed_ticks(repo)
    start = T0.replace(minute=30, second=0)  # 07:30 не кратно 4 минутам — один бар
    status, body = await get(client, "/api/v1/footprint", instrument="SBER",
                             minutes=4, **{"from": start.isoformat()})  # fmt: skip
    assert status == 200
    check(body, "Footprint")
    levels = body["levels"]
    assert [lv["price"] for lv in levels] == [299.8, 300.0, 300.1, 300.2, 300.5]
    assert levels[0] == {"price": 299.8, "buy_volume": 0, "sell_volume": 0, "delta": 0}
    totals = body["totals"]
    assert totals == {"volume": 26, "buy_volume": 12, "sell_volume": 11, "unknown_volume": 3,
                      "delta": 1, "poc": 300.0, "high": 300.5, "low": 299.8}  # fmt: skip

    _, candles = await get(client, "/api/v1/candles", instrument="SBER", tf="1m",
                           **{"from": start.isoformat(),
                              "to": (start + timedelta(minutes=4)).isoformat()})  # fmt: skip
    candle_volume = sum(c["volume"] for c in candles["candles"])
    level_volume = sum(lv["buy_volume"] + lv["sell_volume"] for lv in levels)
    assert candle_volume == level_volume + totals["unknown_volume"] == totals["volume"]
    assert body["quality"]["days"] == [{"day": "2026-10-13", "source": "sqlite", "verdict": None}]

    _, empty = await get(client, "/api/v1/footprint", instrument="SBER",
                         **{"from": (start + timedelta(hours=3)).isoformat()})  # fmt: skip
    check(empty, "Footprint")
    assert empty["levels"] == [] and empty["totals"]["poc"] is None
    for params in ({"from": (start + timedelta(seconds=30)).isoformat()}, {}):
        status, err = await get(client, "/api/v1/footprint", instrument="SBER", **params)
        assert (status, err["code"]) == (400, "BAD_PARAMS")


# --------------------------------------------------------------------------- #
# Кластерные бары (SPEC-0017)
# --------------------------------------------------------------------------- #
async def test_api_bars(env: tuple[Env, Any]) -> None:
    """SPEC-0017 G-6, G-7 (A-11): /bars — закрытые бары окна по контракту, параметры
    классификатора, фильтр метки, ссылки previous/next, ссылка на footprint бара."""
    state, client = env
    repo = state.repos["SBER"]
    t = T0.replace(minute=30, second=0)
    s = timedelta(seconds=10)
    repo.insert_ticks([tick_row(t, 300.05, 2, "BUY"), tick_row(t + s, 300.00, 40, "SELL"),
                       tick_row(t + 2 * s, 300.12, 3, "BUY"),
                       tick_row(t + timedelta(minutes=5), 300.20, 5, "SELL"),
                       tick_row(t + timedelta(minutes=6), 300.15, 6, "SELL")])  # fmt: skip
    window = {"from": t.isoformat(), "to": (t + timedelta(minutes=10)).isoformat()}
    status, body = await get(client, "/api/v1/bars", instrument="SBER", tf="5m", **window)
    assert status == 200
    check(body, "Bars")
    assert body["classifier"] == {"version": "bars-v1", "level_step_ticks": 1,
                                  "min_body_levels": 1, "super_min_gap_levels": 1,
                                  "poc_tie": "nearest_to_body"}  # fmt: skip
    first, second = body["bars"]
    assert first["open_time"] == api_mod.iso(t) and first["timeframe"] == "5m"
    assert (first["label"], first["kind"], first["direction"], first["grade"]) == (
        "DU1", "D", "U", 1)  # fmt: skip
    assert (first["gap_levels"], first["super"], first["poc_price"]) == (4, True, 300.0)
    assert (first["quality"], first["revision"], first["secid"]) == ("ok", "preliminary", "SBER")
    assert first["uid"] is None  # SPEC-0018 G-8: соответствие secid → uid не сохранено
    assert first["_links"]["footprint"]["href"].startswith("/api/v1/footprint?instrument=SBER")
    assert second["label"] == "SD2"
    links = body["_links"]
    assert {"self", "previous", "next"} <= set(links)
    assert links["previous"]["href"].endswith(
        f"from={api_mod.iso(t - timedelta(minutes=10))}&to={api_mod.iso(t)}")  # fmt: skip
    after = t + timedelta(minutes=10)
    assert links["next"]["href"].endswith(
        f"from={api_mod.iso(after)}&to={api_mod.iso(after + timedelta(minutes=10))}")  # fmt: skip

    _, only = await get(client, "/api/v1/bars", instrument="SBER", tf="5m", label="SD2,SD1",
                        **window)  # fmt: skip
    check(only, "Bars")
    assert [b["label"] for b in only["bars"]] == ["SD2"]
    _, latest = await get(client, "/api/v1/bars", instrument="SBER")  # последние сутки
    check(latest, "Bars")
    assert "next" not in latest["_links"] and len(latest["bars"]) == 2
    _, empty = await get(client, "/api/v1/bars", instrument="Si_CONTINUOUS", tf="1h")
    check(empty, "Bars")
    assert empty["bars"] == []


async def test_api_bars_params(env: tuple[Env, Any]) -> None:
    """SPEC-0017 G-7 (A-11): tf вне bars.timeframes, неизвестная метка, нет инструмента —
    ошибки; окно больше лимита таймфрейма — WINDOW_TOO_LARGE."""
    _, client = env
    to = T0.isoformat()
    for params in ({"instrument": "SBER", "tf": "1m"}, {"instrument": "SBER", "label": "XX1"},
                   {"tf": "5m"}):  # fmt: skip
        status, err = await get(client, "/api/v1/bars", **params)
        assert (status, err["code"]) == (400, "BAD_PARAMS"), params
    status, err = await get(client, "/api/v1/bars", instrument="GAZP")
    assert (status, err["code"]) == (404, "UNKNOWN_INSTRUMENT")
    status, err = await get(client, "/api/v1/bars", instrument="SBER", tf="5m",
                            **{"from": (T0 - timedelta(days=8)).isoformat(), "to": to})  # fmt: skip
    assert (status, err["code"]) == (400, "WINDOW_TOO_LARGE")


# --------------------------------------------------------------------------- #
# Нагрузка (G-2)
# --------------------------------------------------------------------------- #
async def test_api_window_limits(env: tuple[Env, Any]) -> None:
    """SPEC-0016 A-9 (G-2): окно больше лимита — 400 WINDOW_TOO_LARGE с лимитом в detail."""
    _, client = env
    to = T0.isoformat()
    cases = [
        ("/api/v1/candles", {"instrument": "SBER", "tf": "1m",
                             "from": (T0 - timedelta(days=2, minutes=1)).isoformat(), "to": to}),
        ("/api/v1/candles", {"instrument": "SBER", "tf": "5m",
                             "from": (T0 - timedelta(days=8)).isoformat(), "to": to}),
        ("/api/v1/candles", {"instrument": "SBER", "tf": "1h",
                             "from": (T0 - timedelta(days=32)).isoformat(), "to": to}),
        ("/api/v1/quality", {"from": (T0 - timedelta(days=8)).isoformat(), "to": to}),
        ("/api/v1/events", {"from": (T0 - timedelta(days=32)).isoformat(), "to": to}),
    ]  # fmt: skip
    for path, params in cases:
        status, err = await get(client, path, **params)
        assert (status, err["code"]) == (400, "WINDOW_TOO_LARGE"), (path, params)
        assert "Не больше" in err["detail"]
    ok = {"instrument": "SBER", "tf": "1h", "from": (T0 - timedelta(days=31)).isoformat(), "to": to}
    assert (await get(client, "/api/v1/candles", **ok))[0] == 200
    status, err = await get(client, "/api/v1/footprint", instrument="SBER", minutes=241,
                            **{"from": T0.replace(second=0).isoformat()})  # fmt: skip
    assert (status, err["code"]) == (400, "BAD_PARAMS")


async def test_api_busy(cfg: AppConfig, monkeypatch: pytest.MonkeyPatch,
                        caplog: pytest.LogCaptureFixture) -> None:  # fmt: skip
    """SPEC-0016 A-9 (G-2): тяжёлое чтение одно; ждавший слота дольше срока — 503 BUSY
    с Retry-After; лёгкие запросы при этом обслуживаются."""
    state = Env(cfg)
    api = ReadApi(cfg, state.repos, state.signal_repo, lambda _n: None, KEY, slot_wait_sec=0.2)
    release = asyncio.Event()
    loop = asyncio.get_running_loop()

    def slow(*args: Any) -> pd.DataFrame:
        asyncio.run_coroutine_threadsafe(release.wait(), loop).result(timeout=5)
        return pd.DataFrame(columns=reader.CANDLE_COLUMNS)

    monkeypatch.setattr(reader, "get_candles", slow)
    caplog.set_level(logging.INFO)
    async with TestClient(TestServer(api.app())) as client:
        first = asyncio.create_task(client.get("/api/v1/candles", params={"instrument": "SBER"},
                                               headers=AUTH))  # fmt: skip
        await asyncio.sleep(0.05)
        bar = {"instrument": "SBER", "from": T0.replace(second=0).isoformat()}
        resp = await client.get("/api/v1/footprint", headers=AUTH, params=bar)
        assert resp.status == 503
        assert resp.headers["Retry-After"] == "2"
        assert (await resp.json())["code"] == "BUSY"
        assert (await client.get("/api/v1/instruments", headers=AUTH)).status == 200
        release.set()
        assert (await first).status == 200
    assert "API_BUSY" in caplog.text


async def test_api_reads_off_loop(cfg: AppConfig, monkeypatch: pytest.MonkeyPatch,
                                  caplog: pytest.LogCaptureFixture) -> None:  # fmt: skip
    """SPEC-0016 A-10 (G-2): блокирующее чтение идёт в потоке — цикл событий свободен;
    запрос дольше 1 с — API_SLOW с путём, без параметров и заголовков."""
    state = Env(cfg)

    def blocking(*args: Any) -> pd.DataFrame:
        time.sleep(1.2)
        return pd.DataFrame(columns=reader.CANDLE_COLUMNS)

    monkeypatch.setattr(reader, "get_candles", blocking)
    caplog.set_level(logging.INFO)
    lags: list[float] = []
    stop = asyncio.Event()

    async def probe() -> None:
        while not stop.is_set():
            started = time.perf_counter()
            await asyncio.sleep(0.01)
            lags.append(time.perf_counter() - started - 0.01)

    async with TestClient(TestServer(state.api.app())) as client:
        task = asyncio.create_task(probe())
        resp = await client.get("/api/v1/candles", params={"instrument": "SBER", "tf": "5m"},
                                headers=AUTH)  # fmt: skip
        stop.set()
        await task
    assert resp.status == 200
    assert len(lags) > 50 and max(lags) < 0.2
    slow = [r.getMessage() for r in caplog.records if "API_SLOW" in r.getMessage()]
    assert slow and slow[0].startswith("API_SLOW GET /api/v1/candles ") and "?" not in slow[0]


async def test_stream_bar_equals_api_bar(env: tuple[Env, Any]) -> None:
    """SPEC-0018 A-1, A-8 (G-1, G-8): поле bar записи cluster.bars — тот же объект, что
    элемент bars ответа /api/v1/bars (включая uid и _links)."""
    from cluster_source import cluster_bars
    from cluster_source.signals import events as ev

    state, client = env
    repo = state.repos["SBER"]
    repo.save_uid("SBER", "e6123145-9665-43e0-8413-cd61b8aa9b13", "BBG004730N88", "x")
    t = T0.replace(minute=30, second=0)
    s = timedelta(seconds=10)
    repo.insert_ticks([tick_row(t, 300.05, 2, "BUY"), tick_row(t + s, 300.0, 40, "SELL"),
                       tick_row(t + timedelta(minutes=6), 300.15, 6, "SELL")])  # fmt: skip
    window = {"from": t.isoformat(), "to": (t + timedelta(minutes=10)).isoformat()}
    status, body = await get(client, "/api/v1/bars", instrument="SBER", tf="5m", **window)
    assert status == 200
    check(body, "Bars")
    rows = reader.get_cluster_bars(state.cfg, repo, "SBER", t, t + timedelta(minutes=10), "5m",
                                   state.now[0])  # fmt: skip
    streamed = [
        json.loads(ev.to_fields(ev.bar_event(cluster_bars.bar_resource(row),
                                             t + timedelta(minutes=5)))["bar"])
        for row in rows
    ]  # fmt: skip
    assert streamed == body["bars"] and len(streamed) == 2
    assert body["bars"][0]["uid"] == "e6123145-9665-43e0-8413-cd61b8aa9b13"
