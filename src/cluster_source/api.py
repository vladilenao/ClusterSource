"""REST API только для чтения для UI (SPEC-0016).

Сервер ``aiohttp.web`` внутри процесса сбора: только ``GET``/``HEAD``, только
``127.0.0.1``, по ключу ``Authorization: Bearer`` из переменной окружения
``CLUSTER_SOURCE_API_TOKEN``. Данные — только через :mod:`cluster_source.reader`
и читающие методы репозиториев (инвариант A1).

* **Сбор важнее API (G-2).** Каждое чтение — в ``asyncio.to_thread``; тяжёлые
  (свечи, footprint) — не больше одного одновременно, остальные — не больше
  двух; слот ждут не дольше 10 с, иначе ``503 BUSY``. Окна запросов ограничены.
* **Качество рядом с данными (G-3).** Свечи и footprint несут качество окна.
* **Итог сигнала — как в хранилище (G-4).** ``/events`` ничего не пересчитывает.
* **Доступ (G-5).** Чужой ``Host`` — ``421``, без ключа — ``401``; ключ не
  попадает ни в лог, ни в ответы.

Ответы — ``application/hal+json`` (поля и ``_links``), ошибки —
``application/problem+json`` (RFC 9457) с полем ``code``. Контракт —
``docs/contracts/openapi/cluster-source-read.openapi.yaml``.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hmac
import json
import logging
import os
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, TypeVar

import numpy as np
import pandas as pd
from aiohttp import web
from yarl import URL

from cluster_source import cluster_bars, reader
from cluster_source.config import AppConfig, Instrument
from cluster_source.database import MarketDataRepository, SignalRepository

logger = logging.getLogger(__name__)

T = TypeVar("T")

#: SPEC-0016 G-5: ключ — только из окружения; адрес — только loopback.
TOKEN_ENV = "CLUSTER_SOURCE_API_TOKEN"
HOST = "127.0.0.1"
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
API_VERSION = "1.2.0"
#: SPEC-0019 G-7: ``GET /api/v1/instruments?kind=…``.
KIND_CONFIG = "config"
KIND_CONTRACTS = "contracts"
KIND_ALL = "all"
INSTRUMENT_KINDS = (KIND_CONFIG, KIND_CONTRACTS, KIND_ALL)
#: Причина «детекторы выключены» у хранилища контракта (сигналов нет, SPEC-0014).
DETECTORS_CONTRACT_STORAGE = "contract_storage"
HAL_JSON = "application/hal+json"
PROBLEM_JSON = "application/problem+json"
CONTRACT_PATH = (
    Path(__file__).resolve().parents[2] / "docs/contracts/openapi/cluster-source-read.openapi.yaml"
)

#: SPEC-0016 G-2: ожидание слота чтения и порог «медленного» запроса.
SLOT_WAIT_SEC = 10.0
SLOW_REQUEST_SEC = 1.0
RETRY_AFTER_SEC = 2

#: Ограничения окна (SPEC-0016 «Ограничения окна»).
CANDLE_LIMITS: dict[str, timedelta] = {
    "1m": timedelta(days=2),
    "5m": timedelta(days=7),
    "15m": timedelta(days=31),
    "1h": timedelta(days=31),
}
FOOTPRINT_MAX_MINUTES = 240
FOOTPRINT_DEFAULT_MINUTES = 5
EVENTS_MAX_WINDOW = timedelta(days=31)
QUALITY_MAX_WINDOW = timedelta(days=7)
EVENTS_DEFAULT_LIMIT = 200
EVENTS_MAX_LIMIT = 1000
DEFAULT_SPAN = timedelta(days=1)
MSK = timedelta(hours=3)

SIGNAL_TYPES = ("large_aggressor", "volume_spike", "stacked_imbalance", "absorption")
SIGNAL_STATUSES = {
    "pending": "PENDING",
    "confirmed": "CONFIRMED",
    "revoked": "REVOKED",
    "suppressed": "SUPPRESSED",
}


#: Нет базы инструмента (сбор ещё не писал): ответы пустые, базу не создаём (G-1).
UNKNOWN_STATE: dict[str, object] = {"state": "UNKNOWN", "reasons": [], "since": None}


def _empty_quality() -> dict[str, object]:
    return {"days": [], "marked": [], "verified_until": None, "gap": [], "repaired": []}


class Problem(Exception):
    """Ошибка запроса в виде ``application/problem+json`` (RFC 9457)."""

    def __init__(
        self,
        status: int,
        code: str,
        title: str,
        detail: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(title)
        self.status = status
        self.code = code
        self.title = title
        self.detail = detail
        self.headers = dict(headers or {})

    def response(self) -> web.Response:
        body: dict[str, object] = {
            "type": "about:blank",
            "title": self.title,
            "status": self.status,
            "code": self.code,
        }
        if self.detail:
            body["detail"] = self.detail
        return web.Response(
            status=self.status,
            text=json.dumps(body, ensure_ascii=False),
            content_type=PROBLEM_JSON,
            headers=self.headers,
        )


# ---------------------------------------------------------------------- #
# Сериализация
# ---------------------------------------------------------------------- #
def iso(moment: datetime) -> str:
    """UTC ISO 8601 с микросекундами и ``Z`` — как в ``cluster.events``."""
    moment = moment if moment.tzinfo else moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _iso_text(value: object) -> str | None:
    """Строка времени из хранилища (``+00:00`` или ``Z``) → ISO с ``Z``; пусто → ``None``."""
    if value is None or (isinstance(value, float) and np.isnan(value)) or value == "":
        return None
    moment: datetime = pd.Timestamp(str(value)).to_pydatetime()
    return iso(moment)


def _opt(value: object) -> object:
    """``None`` вместо NaN/None из pandas."""
    if value is None:
        return None
    if isinstance(value, float) and np.isnan(value):
        return None
    return value


def _default(value: object) -> object:
    if isinstance(value, datetime):
        return iso(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, np.integer):
        return int(value)
    if isinstance(value, np.floating):
        return float(value)
    if isinstance(value, np.bool_):
        return bool(value)
    raise TypeError(f"{type(value).__name__} не сериализуется")


def _dumps(body: object) -> str:
    return json.dumps(body, ensure_ascii=False, default=_default)


def _hal(body: dict[str, object]) -> web.Response:
    return web.Response(text=_dumps(body), content_type=HAL_JSON)


def _href(path: str, **query: str | int) -> dict[str, str]:
    return {"href": str(URL(path).with_query({k: str(v) for k, v in query.items()}))}


# ---------------------------------------------------------------------- #
# Параметры запроса
# ---------------------------------------------------------------------- #
def _parse_time(request: web.Request, name: str) -> datetime | None:
    raw = request.query.get(name)
    if raw is None or raw == "":
        return None
    try:
        moment = datetime.fromisoformat(raw.strip().replace(" ", "+"))
    except ValueError as exc:
        raise Problem(400, "BAD_PARAMS", f"Параметр {name}: не время ISO 8601") from exc
    return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)


def _parse_int(request: web.Request, name: str, default: int, lo: int, hi: int) -> int:
    raw = request.query.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise Problem(400, "BAD_PARAMS", f"Параметр {name}: не целое число") from exc
    if not lo <= value <= hi:
        raise Problem(400, "BAD_PARAMS", f"Параметр {name}: от {lo} до {hi}")
    return value


def _many(request: web.Request, name: str) -> list[str]:
    """Повторяемый параметр: ``?x=a&x=b`` или ``?x=a,b``."""
    values: list[str] = []
    for raw in request.query.getall(name, []):
        values.extend(v.strip() for v in raw.split(",") if v.strip())
    return values


def _days_text(span: timedelta) -> str:
    return f"{span.days} дн." if span.days else f"{int(span.total_seconds() // 60)} мин"


def _host_name(host: str | None) -> str | None:
    if not host:
        return None
    try:
        return URL(f"http://{host}").host
    except ValueError:
        return None


# ---------------------------------------------------------------------- #
# Приложение
# ---------------------------------------------------------------------- #
class ReadApi:
    """Обработчики API; зависимости — через конструктор (DI)."""

    def __init__(
        self,
        config: AppConfig,
        repos: Mapping[str, MarketDataRepository],
        signal_repo: SignalRepository | None,
        detector_status: Callable[[str], str | None],
        token: str,
        *,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        slot_wait_sec: float = SLOT_WAIT_SEC,
    ) -> None:
        if not token:
            raise ValueError("ключ API пуст")
        self._config = config
        #: Инструменты config.yaml — список ``/instruments`` по умолчанию и ``/quality``.
        self._instruments: dict[str, Instrument] = {
            i.storage_name: i for i in config.instruments if i.storage_name in repos
        }
        #: SPEC-0019 G-1: хранилища контрактов SPEC-0014 (:meth:`set_storages`).
        self._storages: dict[str, Instrument] = {}
        self._repos: dict[str, MarketDataRepository] = dict(repos)
        self._signal_repo = signal_repo
        self._detector_status = detector_status
        self._token = token.encode()
        self._now = now
        self._slot_wait = slot_wait_sec
        self._heavy = asyncio.Semaphore(1)
        self._light = asyncio.Semaphore(2)
        self._baseline: dict[str, dict[str, object]] = {}

    def invalidate_baseline(self) -> None:
        """Окно норм меняется только после ночного обслуживания: сбросить кэш."""
        self._baseline.clear()

    def set_storages(
        self, storages: Iterable[Instrument], repos: Mapping[str, MarketDataRepository]
    ) -> None:
        """SPEC-0019 G-1: хранилища контрактов — ключи ``instrument`` эндпоинтов чтения.

        Вызывается при каждом определении хранилищ (старт, ночь, повтор G-8);
        базы не создаются — ``repos`` уже открыты процессом сбора.
        """
        found = {
            i.storage_name: i
            for i in storages
            if i.storage_name in repos and i.storage_name not in self._instruments
        }
        for name in found:
            self._repos[name] = repos[name]
        self._storages = found

    def app(self) -> web.Application:
        @web.middleware
        async def guard(
            request: web.Request, handler: Callable[[web.Request], Awaitable[web.StreamResponse]]
        ) -> web.StreamResponse:
            return await self._guard(request, handler)

        app = web.Application(middlewares=[guard])
        app.router.add_get("/api/v1", self.root)
        app.router.add_get("/api/v1/instruments", self.instruments)
        app.router.add_get("/api/v1/events", self.events)
        app.router.add_get("/api/v1/quality", self.quality)
        app.router.add_get("/api/v1/candles", self.candles)
        app.router.add_get("/api/v1/footprint", self.footprint)
        app.router.add_get("/api/v1/bars", self.bars)
        app.router.add_get("/openapi.yaml", self.openapi)
        return app

    # ------------------------------------------------------------------ #
    # Доступ, ошибки, наблюдаемость (G-5)
    # ------------------------------------------------------------------ #
    def _authorized(self, request: web.Request) -> bool:
        scheme, _, value = request.headers.get("Authorization", "").partition(" ")
        return scheme.lower() == "bearer" and hmac.compare_digest(
            value.strip().encode(), self._token
        )

    async def _guard(
        self,
        request: web.Request,
        handler: Callable[[web.Request], Awaitable[web.StreamResponse]],
    ) -> web.StreamResponse:
        started = time.perf_counter()
        response: web.StreamResponse
        try:
            # SPEC-0016 G-5: защита от DNS rebinding — до проверки ключа.
            if _host_name(request.host) not in LOOPBACK_HOSTS:
                raise Problem(421, "BAD_HOST", "Принимаются только запросы на loopback-адрес")
            if request.path != "/openapi.yaml" and not self._authorized(request):
                raise Problem(
                    401,
                    "UNAUTHORIZED",
                    "Нужен ключ доступа",
                    headers={"WWW-Authenticate": "Bearer"},
                )
            response = await handler(request)
        except Problem as exc:
            response = exc.response()
        except web.HTTPException as exc:  # маршрутизатор: 404, 405
            code = {404: "NOT_FOUND", 405: "METHOD_NOT_ALLOWED"}.get(exc.status, "HTTP_ERROR")
            headers = {"Allow": exc.headers["Allow"]} if "Allow" in exc.headers else None
            response = Problem(exc.status, code, exc.reason, headers=headers).response()
        except Exception:
            logger.exception("API_ERROR %s %s", request.method, request.path)
            response = Problem(500, "INTERNAL", "Внутренняя ошибка").response()
        elapsed = time.perf_counter() - started
        if elapsed > SLOW_REQUEST_SEC:
            logger.info("API_SLOW %s %s %.1f с", request.method, request.path, elapsed)
        return response

    async def _run(self, slot: asyncio.Semaphore, fn: Callable[..., T], *args: Any) -> T:
        """Чтение в потоке под слотом (SPEC-0016 G-2). Слот освобождается, когда поток
        закончил, даже если клиент ушёл раньше: тяжёлое чтение одно в любой момент."""
        try:
            await asyncio.wait_for(slot.acquire(), timeout=self._slot_wait)
        except TimeoutError:
            logger.warning("API_BUSY: чтение ждало слота дольше %.0f с", self._slot_wait)
            raise Problem(
                503,
                "BUSY",
                "Сервер занят чтением, повторите позже",
                headers={"Retry-After": str(RETRY_AFTER_SEC)},
            ) from None
        future = asyncio.ensure_future(asyncio.to_thread(fn, *args))

        def done(fut: asyncio.Future[T]) -> None:
            slot.release()
            if not fut.cancelled():
                fut.exception()  # исключение получает ожидающий; здесь — только «прочитано»

        future.add_done_callback(done)
        return await asyncio.shield(future)

    def _instrument(self, name: str | None) -> Instrument:
        if not name:
            raise Problem(400, "BAD_PARAMS", "Параметр instrument обязателен")
        instrument = self._instruments.get(name) or self._storages.get(name)
        if instrument is None:
            raise Problem(404, "UNKNOWN_INSTRUMENT", f"Инструмента {name} нет в конфигурации")
        return instrument

    def _window(
        self,
        request: web.Request,
        limit: timedelta,
        *,
        default_from: Callable[[datetime], datetime] | None = None,
    ) -> tuple[datetime, datetime]:
        end = _parse_time(request, "to") or self._now()
        start = _parse_time(request, "from")
        if start is None:
            start = default_from(end) if default_from else end - min(DEFAULT_SPAN, limit)
        if start >= end:
            raise Problem(400, "BAD_PARAMS", "from должен быть раньше to")
        if end - start > limit:
            raise Problem(
                400, "WINDOW_TOO_LARGE", "Окно больше допустимого", f"Не больше {_days_text(limit)}"
            )
        return start, end

    # ------------------------------------------------------------------ #
    # Служебное
    # ------------------------------------------------------------------ #
    async def root(self, request: web.Request) -> web.Response:
        return _hal(
            {
                "version": API_VERSION,
                "_links": {
                    "self": {"href": "/api/v1"},
                    "instruments": {"href": "/api/v1/instruments{?kind}", "templated": True},
                    "events": {"href": "/api/v1/events"},
                    "quality": {"href": "/api/v1/quality"},
                    "candles": {
                        "href": "/api/v1/candles{?instrument,tf,from,to}",
                        "templated": True,
                    },
                    "footprint": {
                        "href": "/api/v1/footprint{?instrument,from,minutes}",
                        "templated": True,
                    },
                    "bars": {
                        "href": "/api/v1/bars{?instrument,tf,from,to,label}",
                        "templated": True,
                    },
                    "openapi": {"href": "/openapi.yaml"},
                },
            }
        )

    async def openapi(self, request: web.Request) -> web.Response:
        if not CONTRACT_PATH.exists():
            raise Problem(404, "NOT_FOUND", "Контракт не установлен")
        text = await asyncio.to_thread(CONTRACT_PATH.read_text, encoding="utf-8")
        return web.Response(text=text, content_type="application/yaml")

    # ------------------------------------------------------------------ #
    # /instruments
    # ------------------------------------------------------------------ #
    async def instruments(self, request: web.Request) -> web.Response:
        # SPEC-0019 G-7: по умолчанию — прежний список (config.yaml), КБ2 не меняется.
        kind = request.query.get("kind", KIND_CONFIG)
        if kind not in INSTRUMENT_KINDS:
            raise Problem(400, "BAD_PARAMS", f"kind: одно из {', '.join(INSTRUMENT_KINDS)}")
        chosen: dict[str, Instrument] = {}
        if kind in (KIND_CONFIG, KIND_ALL):
            chosen.update(self._instruments)
        if kind in (KIND_CONTRACTS, KIND_ALL):
            chosen.update(self._storages)
        rows = await self._run(self._light, self._instrument_rows, chosen)
        return _hal(
            {
                "generated_at": self._now(),
                "instruments": rows,
                "_links": {"self": {"href": str(request.rel_url)}},
            }
        )

    def _baseline_of(self, name: str, repo: MarketDataRepository) -> dict[str, object]:
        cached = self._baseline.get(name)
        if cached is None:
            days = reader.get_baseline_days(repo, n=self._config.signals.baseline_days)
            final = sum(1 for _, status in days if status == "FINAL")
            cached = {
                "days": len(days),
                "final": final,
                "archive": len(days) - final,
                "quality": reader.baseline_quality(days),
                "min_days": self._config.signals.baseline_min_days,
            }
            self._baseline[name] = cached
        return cached

    def _instrument_rows(self, chosen: Mapping[str, Instrument]) -> list[dict[str, object]]:
        today = self._now().date()
        rows: list[dict[str, object]] = []
        for name, instrument in chosen.items():
            repo = self._repos[name]
            rows.append(
                self._instrument_row(name, instrument, repo if repo.exists() else None, today)
            )
        return rows

    def _instrument_row(
        self,
        name: str,
        instrument: Instrument,
        repo: MarketDataRepository | None,
        today: date,
    ) -> dict[str, object]:
        storage = instrument.is_contract_storage
        empty_baseline: dict[str, object] = {
            "days": 0,
            "final": 0,
            "archive": 0,
            "quality": "empty",
            "min_days": self._config.signals.baseline_min_days,
        }
        if repo is None:
            state, last_trade, verified = UNKNOWN_STATE, None, None
            baseline, data_from = empty_baseline, None
        else:
            state = reader.get_data_state(repo)
            last_trade = repo.last_tick_time()
            verified = reader.get_verified_until(repo)
            # SPEC-0014: сигналов по хранилищам контрактов нет — окна норм нет.
            baseline = empty_baseline if storage else self._baseline_of(name, repo)
            data_from = repo.first_day()  # SPEC-0019 G-7 (Т-3)
        secid: str | None = instrument.id
        contract: dict[str, object] | None = None
        if instrument.is_continuous:
            saved = None if repo is None else repo.active_contract(today.isoformat())
            secid = None if saved is None else str(saved["ticker"])
            if saved is not None:
                contract = {"day": today, "reason": saved["reason"]}
        reason = DETECTORS_CONTRACT_STORAGE if storage else self._detector_status(name)
        window = instrument.window if storage else None
        return {
            "instrument": name,
            "id": instrument.id,
            "type": instrument.type.value,
            "tick_size": float(instrument.tick_size),
            "lot_size": int(instrument.lot_size),
            "secid": secid,
            "contract": contract,
            "data_state": {
                "state": state["state"],
                "reasons": state["reasons"],
                "since": _iso_text(state["since"]),
            },
            "last_trade_at": last_trade,
            "verified_until": verified,
            "baseline": baseline,
            "detectors": {"enabled": reason is None, "reason": reason},
            # SPEC-0019 G-7: первый день данных; у хранилища контракта — актив и окно.
            "data_from": data_from,
            "underlying": instrument.underlying,
            "window": None if window is None else {"from": window[0], "to": window[1]},
            "_links": {
                "events": _href("/api/v1/events", instrument=name),
                "quality": _href("/api/v1/quality", instrument=name),
                "candles": _href("/api/v1/candles", instrument=name, tf="5m"),
                "bars": _href("/api/v1/bars", instrument=name, tf="5m"),
            },
        }

    # ------------------------------------------------------------------ #
    # /events (G-4)
    # ------------------------------------------------------------------ #
    async def events(self, request: web.Request) -> web.Response:
        start, end = self._window(request, EVENTS_MAX_WINDOW)
        tickers = _many(request, "instrument")
        for name in tickers:
            self._instrument(name)
        types = _many(request, "type")
        if unknown := [t for t in types if t not in SIGNAL_TYPES]:
            raise Problem(400, "BAD_PARAMS", f"Неизвестный type: {', '.join(unknown)}")
        raw_statuses = [s.lower() for s in _many(request, "status")]
        if unknown := [s for s in raw_statuses if s not in SIGNAL_STATUSES]:
            raise Problem(400, "BAD_PARAMS", f"Неизвестный status: {', '.join(unknown)}")
        statuses = [SIGNAL_STATUSES[s] for s in raw_statuses]
        secids = _many(request, "secid")
        limit = _parse_int(request, "limit", EVENTS_DEFAULT_LIMIT, 1, EVENTS_MAX_LIMIT)
        before = _decode_cursor(request.query.get("cursor"))
        filters: dict[str, Any] = {
            "tickers": tickers,
            "types": types,
            "statuses": statuses,
            "secids": secids,
        }

        def read() -> tuple[pd.DataFrame, list[tuple[str, str | None, int]]]:
            repo = self._signal_repo
            if repo is None or not repo.exists():  # G-1: базу сигналов не создаём
                return pd.DataFrame(), []
            page = reader.query_signals(repo, start, end, before=before, limit=limit + 1, **filters)
            return page, reader.count_signals(repo, start, end, **filters)

        page, counted = await self._run(self._light, read)
        records = [] if page.empty else page.to_dict("records")
        rows: list[dict[str, Any]] = [{str(k): v for k, v in r.items()} for r in records]
        links: dict[str, object] = {"self": {"href": str(request.rel_url)}}
        if len(rows) > limit:
            rows = rows[:limit]
            last = rows[-1]
            cursor = _encode_cursor(str(last["window_to"]), str(last["signal_id"]))
            links["next"] = {"href": str(request.rel_url.update_query(cursor=cursor))}
        return _hal(
            {
                "window": {"from": start, "to": end},
                "counts": _counts(counted),
                "events": [_event_item(row) for row in rows],
                "_links": links,
            }
        )

    # ------------------------------------------------------------------ #
    # /quality
    # ------------------------------------------------------------------ #
    async def quality(self, request: web.Request) -> web.Response:
        def msk_day_start(end: datetime) -> datetime:
            local = end + MSK
            return datetime(local.year, local.month, local.day, tzinfo=UTC) - MSK

        start, end = self._window(request, QUALITY_MAX_WINDOW, default_from=msk_day_start)
        names = _many(request, "instrument") or list(self._instruments)
        for name in names:
            self._instrument(name)

        def read() -> list[dict[str, object]]:
            out: list[dict[str, object]] = []
            for name in names:
                repo = self._repos[name]
                if not repo.exists():
                    empty: dict[str, object] = {"verified_until": None, "gap": [], "repaired": []}
                    out.append(
                        {
                            "instrument": name,
                            "state": UNKNOWN_STATE,
                            "intervals": [],
                            "marked": [],
                            "verdicts": empty,
                        }
                    )
                    continue
                state = reader.get_data_state(repo)
                out.append(
                    {
                        "instrument": name,
                        "state": {
                            "state": state["state"],
                            "reasons": state["reasons"],
                            "since": _iso_text(state["since"]),
                        },
                        "intervals": reader.get_quality_intervals(repo, start, end),
                        "marked": reader.get_marked_runs(repo, start, end),
                        "verdicts": reader.get_verdict_runs(repo, start, end),
                    }
                )
            return out

        rows = await self._run(self._light, read)
        return _hal(
            {
                "window": {"from": start, "to": end},
                "instruments": rows,
                "_links": {"self": {"href": str(request.rel_url)}},
            }
        )

    # ------------------------------------------------------------------ #
    # /candles (этап B, G-3, G-6)
    # ------------------------------------------------------------------ #
    async def candles(self, request: web.Request) -> web.Response:
        instrument = self._instrument(request.query.get("instrument"))
        tf = request.query.get("tf", "5m")
        if tf not in CANDLE_LIMITS:
            raise Problem(400, "BAD_PARAMS", f"tf: одно из {', '.join(CANDLE_LIMITS)}")
        start, end = self._window(request, CANDLE_LIMITS[tf])
        name = instrument.storage_name
        repo = self._repos[name]

        def read() -> tuple[pd.DataFrame, dict[str, object], list[dict[str, object]]]:
            if not repo.exists():
                return pd.DataFrame(columns=reader.CANDLE_COLUMNS), _empty_quality(), []
            bars = reader.get_candles(self._config, repo, name, start, end, tf)
            days = set() if bars.empty else set(bars["timestamp"].dt.strftime("%Y-%m-%d"))
            contracts = [
                {"day": day, "secid": self._secid_of(instrument, repo, day)} for day in sorted(days)
            ]
            return bars, reader.get_window_quality(repo, start, end, days), contracts

        bars, quality, contracts = await self._run(self._heavy, read)
        span = end - start
        return _hal(
            {
                "instrument": name,
                "tf": tf,
                "window": {"from": start, "to": end},
                "candles": [_candle(row) for row in bars.itertuples(index=False)],
                "contracts": contracts,
                "quality": quality,
                "_links": {
                    "self": {"href": str(request.rel_url)},
                    "previous": _href(
                        "/api/v1/candles",
                        instrument=name,
                        tf=tf,
                        **{"from": iso(start - span), "to": iso(start)},
                    ),
                    "events": _href(
                        "/api/v1/events", instrument=name, **{"from": iso(start), "to": iso(end)}
                    ),
                },
            }
        )

    @staticmethod
    def _secid_of(instrument: Instrument, repo: MarketDataRepository, day: str) -> str | None:
        return reader.secid_of(instrument, repo, day)

    # ------------------------------------------------------------------ #
    # /footprint (этап B, G-3, G-6)
    # ------------------------------------------------------------------ #
    async def footprint(self, request: web.Request) -> web.Response:
        instrument = self._instrument(request.query.get("instrument"))
        start = _parse_time(request, "from")
        if start is None:
            raise Problem(400, "BAD_PARAMS", "Параметр from обязателен")
        if start.second or start.microsecond:
            raise Problem(400, "BAD_PARAMS", "from должен быть кратен минуте")
        minutes = _parse_int(
            request, "minutes", FOOTPRINT_DEFAULT_MINUTES, 1, FOOTPRINT_MAX_MINUTES
        )
        end = start + timedelta(minutes=minutes)
        name = instrument.storage_name
        repo = self._repos[name]

        def read() -> tuple[pd.DataFrame, dict[str, object], dict[str, object]]:
            if not repo.exists():
                return (
                    pd.DataFrame(columns=reader.LEVEL_COLUMNS),
                    reader.empty_totals(),
                    _empty_quality(),
                )
            levels, totals = reader.get_footprint(self._config, repo, name, start, end)
            days: set[str] = set()
            if int(str(totals["volume"])) > 0:
                last = end - timedelta(microseconds=1)
                days = {start.strftime("%Y-%m-%d"), last.strftime("%Y-%m-%d")}
            return levels, totals, reader.get_window_quality(repo, start, end, days)

        levels, totals, quality = await self._run(self._heavy, read)
        around = timedelta(hours=1)
        return _hal(
            {
                "instrument": name,
                "window": {"from": start, "to": end},
                "tick_size": float(instrument.tick_size),
                "levels": [_level(row) for row in levels.itertuples(index=False)],
                "totals": totals,
                "quality": quality,
                "_links": {
                    "self": {"href": str(request.rel_url)},
                    "candles": _href(
                        "/api/v1/candles",
                        instrument=name,
                        tf="1m",
                        **{"from": iso(start - around), "to": iso(end + around)},
                    ),
                },
            }
        )

    # ------------------------------------------------------------------ #
    # /bars (SPEC-0017)
    # ------------------------------------------------------------------ #
    async def bars(self, request: web.Request) -> web.Response:
        instrument = self._instrument(request.query.get("instrument"))
        bars_cfg = self._config.bars
        tf = request.query.get("tf", "5m")
        if tf not in bars_cfg.timeframes:
            raise Problem(400, "BAD_PARAMS", f"tf: одно из {', '.join(bars_cfg.timeframes)}")
        labels = _many(request, "label")
        if unknown := [lb for lb in labels if lb not in cluster_bars.LABELS]:
            raise Problem(400, "BAD_PARAMS", f"Неизвестная метка: {', '.join(unknown)}")
        # SPEC-0017 G-7: лимиты окна — как у свечей того же таймфрейма.
        start, end = self._window(request, CANDLE_LIMITS[tf])
        name = instrument.storage_name
        repo = self._repos[name]
        now = self._now()

        def read() -> list[dict[str, object]]:
            if not repo.exists():  # SPEC-0016 G-1: базу не создаём
                return []
            return reader.get_cluster_bars(self._config, repo, name, start, end, tf, now)

        rows = await self._run(self._heavy, read)
        if labels:
            rows = [row for row in rows if row["label"] in labels]
        span = end - start
        links: dict[str, object] = {
            "self": {"href": str(request.rel_url)},
            "previous": {
                "href": str(
                    request.rel_url.update_query({"from": iso(start - span), "to": iso(start)})
                )
            },
        }
        if end < now:  # пагинация окнами времени: следующее окно — только в прошлом
            links["next"] = {
                "href": str(request.rel_url.update_query({"from": iso(end), "to": iso(end + span)}))
            }
        return _hal(
            {
                "instrument": name,
                "tf": tf,
                "window": {"from": start, "to": end},
                "classifier": {
                    "version": bars_cfg.classifier_version,
                    "level_step_ticks": bars_cfg.step_of(instrument),
                    "min_body_levels": bars_cfg.min_body_levels,
                    "super_min_gap_levels": bars_cfg.super_min_gap_levels,
                    "poc_tie": bars_cfg.poc_tie,
                },
                # SPEC-0018 G-1: тот же объект, что поле bar записи cluster.bars.
                "bars": [cluster_bars.bar_resource(row) for row in rows],
                "_links": links,
            }
        )


# ---------------------------------------------------------------------- #
# Строки ответа
# ---------------------------------------------------------------------- #
def _encode_cursor(window_to: str, signal_id: str) -> str:
    raw = json.dumps([window_to, signal_id]).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_cursor(raw: str | None) -> tuple[str, str] | None:
    if not raw:
        return None
    try:
        decoded = json.loads(base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)))
        if (
            isinstance(decoded, list)
            and len(decoded) == 2
            and all(isinstance(v, str) for v in decoded)
        ):
            return decoded[0], decoded[1]
    except (binascii.Error, ValueError, UnicodeDecodeError):
        pass
    raise Problem(400, "BAD_PARAMS", "Неверный cursor")


def _counts(rows: list[tuple[str, str | None, int]]) -> dict[str, object]:
    revoked: dict[str, int] = {}
    suppressed: dict[str, int] = {}
    pending = confirmed = 0
    for status, reason, n in rows:
        if status == "PENDING":
            pending += n
        elif status == "CONFIRMED":
            confirmed += n
        elif status == "REVOKED":
            revoked[reason or ""] = revoked.get(reason or "", 0) + n
        elif status == "SUPPRESSED":
            suppressed[reason or ""] = suppressed.get(reason or "", 0) + n
    return {
        "pending": pending,
        "confirmed": confirmed,
        "revoked": revoked,
        "suppressed": suppressed,
    }


def _event_item(row: dict[str, Any]) -> dict[str, object]:
    """Событие ленты: статус, итог и причина — как в ``signals``; поля сигнала — из
    сохранённого события без изменений (SPEC-0016 G-4)."""
    event = json.loads(str(row["event_json"]))
    name = str(row["ticker"])
    window_from = reader.parse_utc(row["window_from"])
    window_to = reader.parse_utc(row["window_to"])
    timeframe = str(event.get("timeframe", ""))
    tf = "1m" if timeframe in ("tick", "1m") else "5m"
    minutes = max(1, int((window_to - window_from).total_seconds() // 60))
    return {
        "signal_id": row["signal_id"],
        "instrument": name,
        "secid": event.get("secid"),
        "type": row["event_type"],
        "class": row["class"],
        "direction": row["direction"],
        "timeframe": event.get("timeframe"),
        "timestamp": event.get("timestamp"),
        "window": {"from": row["window_from"], "to": row["window_to"]},
        "emitted_at": row["emitted_at"],
        "verify_deadline": row["verify_deadline"],
        "status": row["status"],
        "outcome": _opt(row["outcome"]),
        "reason": _opt(row["reason"]),
        "resolved_at": _opt(row["resolved_at"]),
        "baseline_quality": event.get("baseline_quality"),
        "baseline_days": event.get("baseline_days"),
        "payload": event.get("payload"),
        "_links": {
            "candles": _href(
                "/api/v1/candles",
                instrument=name,
                tf=tf,
                **{
                    "from": iso(window_from - timedelta(hours=2)),
                    "to": iso(window_to + timedelta(hours=1)),
                },
            ),
            "footprint": _href(
                "/api/v1/footprint",
                instrument=name,
                minutes=minutes,
                **{"from": iso(window_from.replace(second=0, microsecond=0))},
            ),
        },
    }


def _level(row: Any) -> dict[str, object]:
    return {
        "price": float(row.price),
        "buy_volume": int(row.buy_volume),
        "sell_volume": int(row.sell_volume),
        "delta": int(row.delta),
    }


def _candle(row: Any) -> dict[str, object]:
    return {
        "t": row.timestamp.to_pydatetime(),
        "o": float(row.open),
        "h": float(row.high),
        "l": float(row.low),
        "c": float(row.close),
        "volume": int(row.volume),
        "buy_volume": int(row.buy_volume),
        "sell_volume": int(row.sell_volume),
        "unknown_volume": int(row.unknown_volume),
        "delta": int(row.delta),
        "trades": int(row.trades),
    }


# ---------------------------------------------------------------------- #
# Запуск в процессе сбора
# ---------------------------------------------------------------------- #
class ApiServer:
    """Запущенный сервер: остановка и сброс кэша окна норм."""

    def __init__(self, api: ReadApi, runner: web.AppRunner) -> None:
        self.api = api
        self._runner = runner

    def invalidate_baseline(self) -> None:
        self.api.invalidate_baseline()

    async def stop(self) -> None:
        await self._runner.cleanup()


async def start_api(
    config: AppConfig,
    repos: Mapping[str, MarketDataRepository],
    signal_repo: SignalRepository | None,
    detector_status: Callable[[str], str | None],
) -> ApiServer | None:
    """Запускает сервер API, если он включён и задан ключ (SPEC-0016 G-2, G-5).

    Без ключа или при ошибке старта (порт занят) — ``None`` и строка в логе;
    сбор продолжается в любом случае.
    """
    if not config.api.enabled:
        return None
    token = os.environ.get(TOKEN_ENV, "").strip()
    if not token:
        logger.warning("API_DISABLED: нет ключа в окружении (%s)", TOKEN_ENV)
        return None
    api = ReadApi(config, repos, signal_repo, detector_status, token)
    runner = web.AppRunner(api.app(), access_log=None)
    try:
        await runner.setup()
        await web.TCPSite(runner, HOST, config.api.port).start()
    except Exception as exc:  # noqa: BLE001 - сервер не должен ронять сбор (G-2)
        logger.error("API_FAILED: %s", exc)
        await runner.cleanup()
        return None
    logger.info("API_LISTEN %s:%d", HOST, config.api.port)
    return ApiServer(api, runner)
