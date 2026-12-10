"""SPEC-0018: поток кластерных баров cluster.bars."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
import yaml
from conftest import make_config
from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012
from test_cluster_bars import SBER, T, ticks

from cluster_source import bars_stream as bs
from cluster_source import cluster_bars as cb
from cluster_source import main as main_mod
from cluster_source import reader
from cluster_source.bars_stream import BarStream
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
from cluster_source.database import BarsRepository, MarketDataRepository
from cluster_source.signals import events as ev

UTC = UTC
ROOT = Path(__file__).resolve().parents[1]
ASYNCAPI = ROOT / "docs/contracts/asyncapi/cluster-source-events.asyncapi.yaml"
OPENAPI = ROOT / "docs/contracts/openapi/cluster-source-read.openapi.yaml"
SI = Instrument(id="Si", type=InstrumentType.CONTINUOUS_FUTURES, tick_size=1, lot_size=1)


class FakeRedis:
    """Redis Streams в памяти: TIME, XADD, XTRIM; ``down`` — Redis недоступен."""

    def __init__(self, clock: list[datetime]) -> None:
        self.stream: list[dict[str, str]] = []
        self.trims: list[str] = []
        self.down = False
        self._clock = clock

    async def time(self) -> tuple[int, int]:
        if self.down:
            raise ConnectionError("Connection refused")
        moment = self._clock[0]
        return (int(moment.timestamp()), moment.microsecond)

    async def xadd(self, name: str, fields: dict[str, str]) -> bytes:
        if self.down:
            raise ConnectionError("Connection refused")
        assert name == "cluster.bars"
        assert all(isinstance(v, str) for v in fields.values())  # поля Stream — строки
        self.stream.append(fields)
        return f"{len(self.stream)}-0".encode()

    async def xtrim(self, name: str, *, minid: str, approximate: bool) -> int:
        assert name == "cluster.bars" and approximate is False  # точный MINID, без MAXLEN
        self.trims.append(minid)
        return 0


def stream_config(tmp_path: Path, instruments: list[Instrument], tfs: tuple[str, ...]) -> AppConfig:
    return replace(
        make_config(tmp_path, instruments),
        bars=BarsConfig(timeframes=tfs, stream=BarsStreamConfig(enabled=True)),
    )


class Harness:
    """Поток баров на временных базах: часы, водяные знаки коллекторов, Redis в памяти."""

    def __init__(self, cfg: AppConfig, now: datetime) -> None:
        self.cfg = cfg
        self.now = [now]
        self.mark: dict[str, datetime | None] = {}
        self.repos = {
            i.storage_name: MarketDataRepository(cfg.storage_root, i) for i in cfg.instruments
        }
        for repo in self.repos.values():
            repo.count_hot()  # базу создаёт коллектор
        self.bars = BarsRepository(cfg.storage_root)
        self.redis = FakeRedis(self.now)
        self.stream = BarStream(
            cfg,
            self.repos,
            self.bars,
            lambda name: self.mark.get(name),
            lambda: self.redis,
            now=lambda: self.now[0],
        )

    def at(self, moment: datetime, mark_delay: float = 3.0) -> None:
        """Сейчас ``moment``; коллекторы записали всё, что пришло до ``moment − mark_delay``."""
        self.now[0] = moment
        self.mark = {name: moment - timedelta(seconds=mark_delay) for name in self.repos}

    async def run(self, *, final: bool = True) -> list[dict[str, Any]]:
        await self.stream.run_once(force_final=final)
        return self.published()

    def published(self) -> list[dict[str, Any]]:
        out = []
        for fields in self.redis.stream:
            event = dict(fields)
            event["bar"] = json.loads(fields["bar"])
            out.append(event)
        return out

    def queued(self) -> list[dict[str, Any]]:
        """Записи outbox по порядку (доставленные и нет)."""
        with self.bars.session() as conn:
            rows = conn.execute("SELECT event_json FROM outbox ORDER BY seq").fetchall()
        return [json.loads(r[0]) for r in rows]


def seed(repo: MarketDataRepository, start: datetime) -> None:
    """Те же сделки, что в тестах SPEC-0017: DU1-бар 5m и следующий SD2, с тикером хранилища."""
    s = timedelta(seconds=10)
    rows = [
        (start, 300.05, 2, "BUY"),
        (start + s, 300.00, 40, "SELL"),
        (start + 2 * s, 300.01, 30, "BUY"),
        (start + 3 * s, 300.08, 3, "UNKNOWN"),
        (start + timedelta(minutes=2), 300.10, 1, "BUY"),
        (start + timedelta(minutes=4, seconds=50), 300.12, 2, "BUY"),
        (start + timedelta(minutes=6), 300.20, 5, "SELL"),
        (start + timedelta(minutes=7), 300.15, 6, "SELL"),
    ]
    name = repo.instrument.storage_name
    repo.insert_ticks(ticks(rows).assign(ticker=name).to_dict("records"))


def keys(events: list[dict[str, Any]]) -> list[tuple[str, str, str]]:
    return [(e["timeframe"], e["open_time"], e["revision"]) for e in events]


@pytest.fixture
def cfg(tmp_path: Path) -> AppConfig:
    return stream_config(tmp_path, [SBER], ("1m", "5m"))


async def started(cfg: AppConfig) -> Harness:
    """Поток запущен в 06:59 (курсоры — на текущий бар), потом пришли сделки 07:00–07:08."""
    h = Harness(cfg, T - timedelta(minutes=1))
    h.at(T - timedelta(minutes=1))
    assert await h.run() == []  # история не переигрывается
    for repo in h.repos.values():
        seed(repo, T)
    return h


def validator(name: str) -> Draft202012Validator:
    registry: Registry[Any] = Registry().with_resources(
        [
            (path.as_uri(), Resource.from_contents(yaml.safe_load(path.read_text("utf-8")),
                                                   default_specification=DRAFT202012))
            for path in (ASYNCAPI, OPENAPI)
        ]
    )  # fmt: skip
    return Draft202012Validator(
        {"$ref": f"{ASYNCAPI.as_uri()}#/components/schemas/{name}"},
        registry=registry,
        format_checker=FormatChecker(),
    )


# --------------------------------------------------------------------------- #
# Контракт (G-1)
# --------------------------------------------------------------------------- #
async def test_bar_event_matches_asyncapi(cfg: AppConfig) -> None:
    """SPEC-0018 A-1 (G-1): запись соответствует AsyncAPI; плоские поля = поля bar;
    bar — тот же объект, что элемент /bars (bar_resource по get_cluster_bars)."""
    h = await started(cfg)
    h.repos["SBER"].save_uid("SBER", "e6123145-9665-43e0-8413-cd61b8aa9b13", "BBG004730N88", "x")
    h.at(T + timedelta(minutes=10, seconds=5))
    events = await h.run()
    assert len(events) == 7  # 1m: 07:00, 02, 04, 06, 07; 5m: 07:00, 07:05
    schema = validator("ClusterBarEvent")
    for fields in h.redis.stream:
        decoded: dict[str, Any] = {**fields, "schema_version": int(fields["schema_version"]),
                                   "bar": json.loads(fields["bar"])}  # fmt: skip
        schema.validate(decoded)
        bar = decoded["bar"]
        for name in ("timeframe", "open_time", "revision", "classifier_version", "uid", "secid"):
            assert decoded[name] == bar[name], name
        assert decoded["ticker"] == bar["instrument"] and decoded["category"] == "cluster_bar"
        close = ev.parse_iso(bar["open_time"]) + timedelta(minutes=cb.TF_MINUTES[bar["timeframe"]])
        assert decoded["timestamp"] == ev.iso(close)
    with pytest.raises(Exception):  # noqa: B017 - bar без обязательного поля
        broken = {**fields, "schema_version": 1, "bar": {**json.loads(fields["bar"])}}
        del broken["bar"]["label"]
        schema.validate(broken)

    rows = reader.get_cluster_bars(
        cfg, h.repos["SBER"], "SBER", T, T + timedelta(minutes=10), "5m", h.now[0]
    )
    api_bars = json.loads(json.dumps([cb.bar_resource(r) for r in rows]))
    stream_bars = [e["bar"] for e in events if e["timeframe"] == "5m"]
    assert stream_bars == api_bars
    assert stream_bars[0]["label"] == "DU1" and stream_bars[1]["label"] == "SD2"


def test_bar_event_id_deterministic(cfg: AppConfig) -> None:
    """SPEC-0018 A-4 (G-4): тот же бар и ревизия — тот же event_id; другая ревизия или
    версия классификатора — другой."""
    repo = MarketDataRepository(cfg.storage_root, SBER)
    seed(repo, T)
    (row, _) = reader.get_cluster_bars(cfg, repo, "SBER", T, T + timedelta(minutes=10), "5m",
                                       T + timedelta(hours=1))  # fmt: skip
    close = T + timedelta(minutes=5)
    first = ev.bar_event(cb.bar_resource(row), close)
    again = ev.bar_event(cb.bar_resource(dict(row)), close)
    assert first["event_id"] == again["event_id"]
    expected = ev.event_id("cluster_bar", "cluster_bar", "SBER",
                           f"5m/{ev.iso(T)}/preliminary/bars-v1")  # fmt: skip
    assert first["event_id"] == expected
    final = ev.bar_event(cb.bar_resource({**row, "revision": "final"}), close)
    v2 = ev.bar_event(cb.bar_resource({**row, "classifier_version": "bars-v2"}), close)
    assert len({first["event_id"], final["event_id"], v2["event_id"]}) == 3
    assert "uid" not in first  # uid неизвестен — поля нет


# --------------------------------------------------------------------------- #
# Каждый бар, ревизии (G-2, G-3)
# --------------------------------------------------------------------------- #
async def test_every_closed_bar_published(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """SPEC-0018 A-2 (G-2): запись на каждый закрытый бар каждого tf, включая NONE и
    degraded; бар без сделок — без записи; бар без secid — BARS_NO_SECID."""
    # SPEC-0019 G-4: непрерывный ряд в потоке — только у актива без хранилищ контрактов.
    cfg = stream_config(tmp_path, [SBER, replace(SI, contracts=0)], ("1m", "5m"))
    h = await started(cfg)
    h.repos["SBER"].save_quality([((T + timedelta(minutes=2)).isoformat(), "stream_gap")], [])
    h.at(T + timedelta(minutes=10, seconds=5))
    with caplog.at_level(logging.WARNING):
        events = await h.run()
    sber = [e for e in events if e["ticker"] == "SBER"]
    assert keys(sber) == [
        ("1m", ev.iso(T + timedelta(minutes=m)), "preliminary") for m in (0, 2, 4, 6, 7)
    ] + [("5m", ev.iso(T), "preliminary"), ("5m", ev.iso(T + timedelta(minutes=5)), "preliminary")]
    degraded = next(e["bar"] for e in sber if (e["timeframe"], e["open_time"]) == ("5m", ev.iso(T)))
    assert (degraded["label"], degraded["quality"], degraded["none_reason"]) == (
        "NONE", "degraded", "quality")  # fmt: skip
    # Непрерывный фьючерс без решения ролла: secid нет — записи нет, предупреждение есть.
    assert not [e for e in events if e["ticker"] == "Si_CONTINUOUS"]
    assert "BARS_NO_SECID Si_CONTINUOUS" in caplog.text
    assert await h.run() == events  # повторный проход ничего не добавляет


async def test_revisions(cfg: AppConfig) -> None:
    """SPEC-0018 A-3 (G-3): preliminary после готовности, final — по verified_until и по дню
    FINAL; не больше одной записи каждой ревизии; preliminary раньше final."""
    h = await started(cfg)
    repo = h.repos["SBER"]
    h.at(T + timedelta(minutes=10, seconds=5))
    await h.run()
    repo.set_meta("recon_verified_until", (T + timedelta(minutes=5)).isoformat())
    h.at(T + timedelta(minutes=21))
    events = await h.run()
    finals = [k for k in keys(events) if k[2] == "final"]
    assert finals == [("1m", ev.iso(T + timedelta(minutes=m)), "final") for m in (0, 2, 4)] + [
        ("5m", ev.iso(T), "final")
    ]
    await h.run()
    assert len(h.published()) == len(events)  # final не повторяется
    repo.set_day_verdict("2026-10-13", "FINAL", (8, 88.0), (8, 88.0), "iss_totals", "")
    events = await h.run()
    counts: dict[tuple[str, str, str], int] = {}
    for key in keys(events):
        counts[key] = counts.get(key, 0) + 1
    assert set(counts.values()) == {1}
    bars = {(e["timeframe"], e["open_time"]) for e in events}
    for tf, open_time in bars:
        order = [
            e["revision"] for e in events if (e["timeframe"], e["open_time"]) == (tf, open_time)
        ]
        assert order == ["preliminary", "final"], (tf, open_time)
    # День FINAL: метка по полным данным, quality ok.
    last = [e for e in events if e["revision"] == "final" and e["timeframe"] == "5m"]
    assert [e["bar"]["quality"] for e in last] == ["ok", "ok"]


async def test_catch_up_final_only(cfg: AppConfig) -> None:
    """SPEC-0018 A-3 (G-3): после простоя бар, уже final к первой сборке, получает только
    final; ещё не сверенный — preliminary."""
    h = await started(cfg)
    h.repos["SBER"].set_meta("recon_verified_until", (T + timedelta(minutes=5)).isoformat())
    h.at(T + timedelta(minutes=31))
    events = await h.run()
    by_bar: dict[tuple[str, str], list[str]] = {}
    for tf, open_time, revision in keys(events):
        by_bar.setdefault((tf, open_time), []).append(revision)
    assert by_bar[("5m", ev.iso(T))] == ["final"]
    assert by_bar[("5m", ev.iso(T + timedelta(minutes=5)))] == ["preliminary"]
    assert by_bar[("1m", ev.iso(T + timedelta(minutes=4)))] == ["final"]
    assert by_bar[("1m", ev.iso(T + timedelta(minutes=6)))] == ["preliminary"]


async def test_final_horizon_expires(cfg: AppConfig, caplog: pytest.LogCaptureFixture) -> None:
    """SPEC-0018 G-3: бар, не ставший final за final_horizon_days, — BARS_FINAL_EXPIRED,
    курсор final проходит его."""
    h = await started(cfg)
    h.at(T + timedelta(minutes=10, seconds=5))
    await h.run()
    h.at(T + timedelta(days=3, minutes=20))
    with caplog.at_level(logging.WARNING):
        await h.run()
    assert "BARS_FINAL_EXPIRED SBER 5m: 2 баров без final" in caplog.text
    assert h.bars.get_meta("final:SBER:5m") == ev.iso(T + timedelta(minutes=20))
    assert not [e for e in h.published() if e["revision"] == "final"]


# --------------------------------------------------------------------------- #
# Готовность и задержка (G-6)
# --------------------------------------------------------------------------- #
async def test_not_before_watermark(cfg: AppConfig) -> None:
    """SPEC-0018 A-6 (G-6): бар публикуется только после водяного знака записи коллектора
    ≥ закрытие + settle_sec."""
    h = await started(cfg)
    close = T + timedelta(minutes=5)
    h.now[0] = close + timedelta(seconds=30)
    h.mark = {"SBER": None}  # коллектор не записал ни одного пакета
    assert await h.run(final=False) == []
    h.mark = {"SBER": close + timedelta(seconds=1.9)}
    assert [k for k in keys(await h.run(final=False)) if k[0] == "5m"] == []
    h.mark = {"SBER": close + timedelta(seconds=2)}
    events = await h.run(final=False)
    assert ("5m", ev.iso(T), "preliminary") in keys(events)
    assert all(e["published_at"].endswith("Z") for e in events)


async def test_bars_late_logged(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """SPEC-0018 A-9 (G-6): preliminary позже 15 с после закрытия — BARS_LATE."""
    h = await started(stream_config(tmp_path, [SBER], ("5m",)))
    close = T + timedelta(minutes=5)
    h.at(close + timedelta(seconds=9))
    with caplog.at_level(logging.WARNING):
        await h.run(final=False)
    assert "BARS_LATE" not in caplog.text
    h.at(T + timedelta(minutes=10, seconds=20))
    with caplog.at_level(logging.WARNING):
        await h.run(final=False)
    assert "BARS_LATE SBER: " in caplog.text and "максимум 20.0 с (5m" in caplog.text


async def test_hour_boundary_build_time(tmp_path: Path) -> None:
    """SPEC-0018 A-9 (G-6): 56 инструментов × 3 таймфрейма на часовой границе собираются
    за ≤ 3 с (по 3 000 сделок за час на инструмент)."""
    instruments = [
        Instrument(id=f"I{i:02d}", type=InstrumentType.SHARE, tick_size=0.01, lot_size=1)
        for i in range(56)
    ]
    cfg = stream_config(tmp_path, instruments, ("5m", "15m", "1h"))
    hour = T + timedelta(hours=1)
    h = Harness(cfg, T)
    h.at(T)
    await h.run()  # курсоры на 07:00
    n = 3000
    for name, repo in h.repos.items():
        frame = pd.DataFrame(
            {
                "timestamp": [T + timedelta(seconds=3600 * k / n) for k in range(n)],
                "price": [300 + (k % 50) * 0.01 for k in range(n)],
                "volume": [1 + k % 7 for k in range(n)],
                "direction": ["BUY" if k % 3 else "SELL" for k in range(n)],
                "trade_id": [f"s{k}" for k in range(n)],
            }
        )
        repo.insert_ticks(frame.assign(ticker=name).to_dict("records"))
    h.at(hour + timedelta(seconds=6))  # водяной знак: закрытие + 3 с ≥ settle_sec
    started_at = time.perf_counter()
    await h.stream.build_preliminary()
    elapsed = time.perf_counter() - started_at
    assert len(h.queued()) == 56 * (12 + 4 + 1)
    print(f"SPEC-0018 A-9: сборка 56 × 3 tf — {elapsed:.2f} с")
    assert elapsed <= 3.0, f"сборка {elapsed:.2f} с"


# --------------------------------------------------------------------------- #
# Доставка (G-5)
# --------------------------------------------------------------------------- #
async def test_bars_outbox_survives_redis_outage(cfg: AppConfig) -> None:
    """SPEC-0018 A-5 (G-5): Redis недоступен — записи ждут в outbox; потом уходят по
    порядку с теми же event_id."""
    h = await started(cfg)
    h.redis.down = True
    h.at(T + timedelta(minutes=10, seconds=5))
    assert await h.run() == []
    queued = h.queued()
    assert len(queued) == 7 and h.bars.outbox_backlog() == 7
    h.at(T + timedelta(minutes=10, seconds=7))
    h.redis.down = False
    events = await h.run()
    assert [e["event_id"] for e in events] == [q["event_id"] for q in queued]
    assert h.bars.outbox_backlog() == 0


async def test_bars_trim(cfg: AppConfig) -> None:
    """SPEC-0018 A-5 (G-5): раз в сутки — точный XTRIM MINID по времени Redis и
    retention_days; из outbox уходит доставленное старше срока."""

    def minid(moment: datetime) -> str:
        cutoff = moment - timedelta(days=cfg.bars.stream.retention_days)
        return f"{int(cutoff.timestamp() * 1000)}-0"

    h = await started(cfg)  # первый проход в 06:59 — первый XTRIM
    assert h.redis.trims == [minid(T - timedelta(minutes=1))]
    h.at(T + timedelta(minutes=10, seconds=5))
    await h.run()
    assert len(h.redis.trims) == 1 and len(h.queued()) == 7  # не чаще раза в сутки
    h.at(T + timedelta(days=8))
    await h.run()
    assert h.redis.trims[1] == minid(T + timedelta(days=8))
    assert h.queued() == []  # доставленное старше срока удалено


# --------------------------------------------------------------------------- #
# Сбои (G-7)
# --------------------------------------------------------------------------- #
async def test_build_error_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """SPEC-0018 A-7 (G-7): ошибка сборки одного инструмента — ERROR, его курсор стоит,
    другой публикуется; после исправления бары догоняются."""
    gazp = Instrument(id="GAZP", type=InstrumentType.SHARE, tick_size=0.01, lot_size=10)
    cfg = stream_config(tmp_path, [SBER, gazp], ("5m",))
    h = await started(cfg)
    original = reader.get_cluster_bars_multi

    def broken(config: AppConfig, repo: Any, ticker: str, *args: Any, **kwargs: Any) -> Any:
        if ticker == "GAZP":
            raise OSError("database or disk is full")
        return original(config, repo, ticker, *args, **kwargs)

    monkeypatch.setattr(reader, "get_cluster_bars_multi", broken)
    h.at(T + timedelta(minutes=10, seconds=5))
    with caplog.at_level(logging.ERROR):
        events = await h.run()
    assert {e["ticker"] for e in events} == {"SBER"}
    assert "BARS_BUILD_FAILED GAZP prelim" in caplog.text
    assert h.bars.get_meta("prelim:GAZP:5m") == ev.iso(T - timedelta(minutes=5))
    monkeypatch.setattr(reader, "get_cluster_bars_multi", original)
    events = await h.run()
    assert len([e for e in events if e["ticker"] == "GAZP"]) == 2


async def test_stream_loop_restarts(
    cfg: AppConfig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """SPEC-0018 A-7 (G-7): упавший цикл перезапускается с BARS_STREAM_FAILED."""
    h = Harness(cfg, T)
    calls: list[int] = []

    async def flaky(*, force_final: bool = False) -> None:
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("boom")
        if len(calls) >= 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(h.stream, "run_once", flaky)
    monkeypatch.setattr(bs, "RESTART_DELAY_SEC", 0)
    monkeypatch.setattr(bs, "PASS_INTERVAL_SEC", 0)
    with caplog.at_level(logging.ERROR), pytest.raises(asyncio.CancelledError):
        await h.stream.run()
    assert len(calls) == 3 and "BARS_STREAM_FAILED" in caplog.text


# --------------------------------------------------------------------------- #
# uid (G-8)
# --------------------------------------------------------------------------- #
async def test_bar_uid(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """SPEC-0018 A-8 (G-8): uid бара — из сохранённого соответствия secid → uid; без него
    null и поля uid в записи нет; смена uid — UID_CHANGED; uid контрактов — из справочника."""
    cfg = stream_config(tmp_path, [SBER, SI], ("5m",))
    h = await started(cfg)
    h.at(T + timedelta(minutes=10, seconds=5))
    events = await h.run()
    assert [e["bar"]["uid"] for e in events] == [None, None] and "uid" not in events[0]

    with caplog.at_level(logging.WARNING):
        main_mod.save_uids(h.repos, [("SBER", "SBER", "uid-old", "BBG1")])
        main_mod.save_uids(h.repos, [("SBER", "SBER", "uid-sber", "BBG1")])
    assert "UID_CHANGED SBER SBER: uid-old → uid-sber" in caplog.text
    (bar, _) = reader.get_cluster_bars(cfg, h.repos["SBER"], "SBER", T, T + timedelta(minutes=10),
                                       "5m", h.now[0])  # fmt: skip
    assert bar["uid"] == "uid-sber"
    assert ev.bar_event(cb.bar_resource(bar), T + timedelta(minutes=5))["uid"] == "uid-sber"

    day = T.date()
    futures = {
        "SiZ6": FuturesMeta("SiZ6", "SPBFUT", day + timedelta(days=60), "FUTSI1", uid="uid-z6"),
        "SiU6": FuturesMeta("SiU6", "SPBFUT", day - timedelta(days=30), "FUTSI0", uid="uid-u6"),
        "BRX6": FuturesMeta("BRX6", "SPBFUT", day + timedelta(days=20), "FUTBR", uid="uid-br"),
    }
    main_mod.save_contract_uids(cfg, h.repos, futures)
    assert h.repos["Si_CONTINUOUS"].uids() == {"SiZ6": "uid-z6", "SiU6": "uid-u6"}
    si = h.repos["Si_CONTINUOUS"]
    si.save_active_contract(day.isoformat(), "SiZ6", "nearest", None, "x")
    rows = reader.get_cluster_bars(cfg, si, "Si_CONTINUOUS", T, T + timedelta(minutes=10), "5m",
                                   h.now[0])  # fmt: skip
    assert [(r["secid"], r["uid"]) for r in rows] == [("SiZ6", "uid-z6")] * 2


# --------------------------------------------------------------------------- #
# Включение (G-9)
# --------------------------------------------------------------------------- #
async def test_stream_disabled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """SPEC-0018 A-10 (G-9): выключено — нет задачи, базы _bars.sqlite3 и клиента Redis;
    включено — задача работает и пишет курсоры."""

    class FakeHub:
        tickers: dict[str, str] = {}

        def __init__(self, *_: Any, **__: Any) -> None:
            pass

        async def run(self) -> None:
            await asyncio.Event().wait()

        async def shutdown(self) -> None:
            pass

        def request_reconnect(self, resolve: bool = False) -> None:
            pass

        def set_collectors(self, _collectors: Any) -> None:
            pass

    async def idle(*_: Any, **__: Any) -> None:
        await asyncio.Event().wait()

    clients: list[str] = []
    monkeypatch.setattr(main_mod, "StreamHub", FakeHub)
    monkeypatch.setattr(main_mod, "make_connection_factory", lambda _c, _r=None: None)
    monkeypatch.setattr(main_mod, "run_maintenance", idle)
    monkeypatch.setattr(main_mod, "run_scheduler", idle)
    monkeypatch.setattr(main_mod, "run_dealer_cleanup", idle)
    monkeypatch.setattr(bs, "redis_client", lambda _c: clients.append("redis") or FakeRedis([T]))
    monkeypatch.setattr(bs, "PASS_INTERVAL_SEC", 0.05)

    base = replace(
        make_config(tmp_path, [SBER]),
        iss=IssConfig(enabled=False),
        batch=BatchConfig(flush_interval_sec=0.05),
    )
    assert base.bars.stream.enabled is False
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(main_mod.amain(base), timeout=0.5)
    assert not (base.storage_root / "_sqlite" / "_bars.sqlite3").exists() and clients == []

    enabled = replace(base, bars=BarsConfig(stream=BarsStreamConfig(enabled=True)))
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(main_mod.amain(enabled), timeout=0.5)
    bars = BarsRepository(enabled.storage_root)
    assert bars.exists() and bars.get_meta("prelim:SBER:5m") is not None
