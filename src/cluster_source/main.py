"""Точка входа в приложение.

Связывает через явную Dependency Injection конфигурацию, репозитории,
автозагрузчик, архиватор (при старте и ежесуточно по расписанию) и
реальновременные коллекторы. Обрабатывает
SIGINT/SIGTERM для корректного завершения: стриминг останавливается, консьюмер
сбрасывает все накопленные тики в SQLite, дескрипторы БД закрываются, и только
потом процесс завершается.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import signal
import subprocess
import sys
from collections import Counter
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import aiohttp

from cluster_source import api as api_mod
from cluster_source import archiver as archiver_mod
from cluster_source import autoload
from cluster_source import contracts as contracts_mod
from cluster_source import final as final_mod
from cluster_source import roll as roll_mod
from cluster_source import schedule as schedule_mod
from cluster_source.bars_stream import BarStream
from cluster_source.collector import DataCollector, InstrumentNotFound
from cluster_source.config import (
    AppConfig,
    FuturesMeta,
    Instrument,
    InstrumentType,
)
from cluster_source.contracts import contract_of
from cluster_source.database import (
    BarsRepository,
    IssTapeRepository,
    MarketDataRepository,
    SignalRepository,
)
from cluster_source.iss import MSK, HttpIssClient, IssCollector
from cluster_source.logsetup import setup_logging
from cluster_source.quality import REASON_BACKLOG, REASON_WRITE_FAILURE
from cluster_source.reconcile import Reconciler
from cluster_source.schedule import Regimes
from cluster_source.signals.engine import DETECTORS_SIGNALS_DISABLED, SignalEngine
from cluster_source.signals.publisher import EventPublisher
from cluster_source.stream_hub import (
    MAX_SUBSCRIPTIONS_PER_STREAM,
    ConnectionFactory,
    HubConnection,
    StreamHub,
)

logger = logging.getLogger("cluster_source")

CONFIG_PATH = Path("config.yaml")

# gRPC по умолчанию разрешает имена встроенным резолвером c-ares. За VPN/прокси
# с собственным DNS (режим fake-ip, интерфейс 198.18.0.0/15) он отвечает
# «Could not contact DNS servers» и стримы не открываются; системный резолвер
# работает. Задаётся до импорта SDK (gRPC читает переменную при инициализации);
# значение из окружения не перезаписывается.
os.environ.setdefault("GRPC_DNS_RESOLVER", "native")

# Необязательный импорт SDK: gRPC-стриминг работает только когда установлен
# T-Invest Python SDK (это жёсткая зависимость, но такой импорт держит модуль
# импортируемым для юнит-тестов, проверяющих логику репозитория/ридера).
# Текущий SDK — `t-tech-investments` (модуль `t_tech`); легаси-пакет
# `tinkoff-investments` предоставляет тот же API стриминга для конвертации
# DTO ниже.
try:  # pragma: no cover - depends on environment
    from t_tech.invest import AsyncClient  # type: ignore[import-not-found,unused-ignore]
    from t_tech.invest.grpc.common import (  # type: ignore[import-not-found,unused-ignore]
        InstrumentStatus as _SdkInstrumentStatus,
    )
    from t_tech.invest.grpc.common import (
        InstrumentType as _SdkInstrumentType,
    )
    from t_tech.invest.grpc.schemas import (  # type: ignore[import-not-found,unused-ignore]
        InfoInstrument,
        MarketDataRequest,
        SubscribeInfoRequest,
        SubscribeTradesRequest,
        SubscriptionAction,
        TradeInstrument,
        TradeSourceType,
    )

    _has_sdk = True
except ImportError:  # pragma: no cover
    AsyncClient = None  # type: ignore[misc,assignment]
    _SdkInstrumentStatus = None  # type: ignore[misc,assignment]
    _SdkInstrumentType = None  # type: ignore[misc,assignment]
    InfoInstrument = None  # type: ignore[misc,assignment]
    MarketDataRequest = None  # type: ignore[misc,assignment]
    SubscribeInfoRequest = None  # type: ignore[misc,assignment]
    SubscriptionAction = None  # type: ignore[misc,assignment]
    SubscribeTradesRequest = None  # type: ignore[misc,assignment]
    TradeInstrument = None  # type: ignore[misc,assignment]
    TradeSourceType = None  # type: ignore[misc,assignment]
    _has_sdk = False

#: Пауза между проходами чистки от дилерских сделок, если остались необработанные дни.
CLEANUP_RETRY_SEC = 1800.0
#: Не больше стольких проходов чистки за запуск (~сутки); остаток — при следующем запуске.
CLEANUP_MAX_PASSES = 48
#: SPEC-0014: справочник фьючерсов для хранилищ контрактов при запуске — не дольше.
STORAGES_TIMEOUT_SEC = 20.0
#: SPEC-0019 G-8: повтор определения хранилищ после сбоя справочника при запуске.
STORAGES_RETRY_SEC = 600.0


async def _resolve_stream_figi(
    client: Any,
    instrument: Instrument,
    futures: list[Any] | None = None,
    repo: MarketDataRepository | None = None,
    iss: IssTapeRepository | None = None,
    volumes: roll_mod.VolumeSource | None = None,
) -> tuple[str, str, str]:
    """Разрешает FIGI, на который подписывается стрим, тикер бумаги на бирже и UID.

    UID нужен для маршрута сообщений открытого интереса (в них нет FIGI, SPEC-0007).

    Тикер нужен сверке с лентой ISS (SPEC-0005): у непрерывного фьючерса это
    тикер активного контракта, у остальных — ``id`` инструмента.

    Для ``continuous_futures`` (например, ``Si``) контракт — решение ролла на
    сегодня (SPEC-0014 G-1); нет решения — оно принимается здесь только по
    локальным данным (лента, кэш итогов ISS), без сети: стрим не ждёт ISS.
    Без хранилища — ближайший по последнему дню торгов (SPEC-0013).
    ``futures`` — уже полученный справочник фьючерсов (один запрос на все).
    """
    instruments_service = client.instruments
    if instrument.is_continuous or instrument.type == InstrumentType.FUTURES_CONTRACT:
        if futures is None:
            response = await instruments_service.futures(
                instrument_status=_SdkInstrumentStatus.INSTRUMENT_STATUS_BASE
            )
            futures = list(response.instruments)
        if instrument.is_continuous:
            metas = autoload.futures_from_sdk(futures)
            today = datetime.now(UTC).date()
            if repo is not None and iss is not None:
                await asyncio.to_thread(
                    roll_mod.ensure_decisions,
                    instrument,
                    repo,
                    iss,
                    metas.values(),
                    [today],
                    volumes or roll_mod.LocalVolumes(iss),
                )
            active = contract_of(instrument, repo, metas, today)
            if active is None:
                raise InstrumentNotFound(
                    f"Не найден активный фьючерсный контракт "
                    f"для непрерывного инструмента {instrument.id}"
                )
            logger.info(
                "Непрерывный %s -> активный контракт %s (последний день торгов %s)",
                instrument.id,
                active.ticker,
                active.active_until,
            )
            uid = next((str(f.uid) for f in futures if f.figi == active.figi), "")
            return active.figi, active.ticker, uid
        matches = [f for f in futures if f.ticker == instrument.id]
        if not matches:
            raise InstrumentNotFound(f"Фьючерсный контракт не найден: {instrument.id}")
        return str(matches[0].figi), instrument.id, str(getattr(matches[0], "uid", ""))

    share = await instruments_service.find_instrument(
        query=instrument.id,
        instrument_kind=_SdkInstrumentType.INSTRUMENT_TYPE_SHARE,
    )
    instruments = getattr(share, "instruments", None) or []
    ticker_matches = [item for item in instruments if item.ticker == instrument.id]
    if not ticker_matches:
        raise InstrumentNotFound(f"Тикер не найден: {instrument.id}")
    # Один и тот же тикер может встречаться на нескольких площадках
    # (например, "T" -> AT&T и TQBR "Т-Технологии"); для спот-акций
    # подходит только бумага основной секции МосБиржи.
    for preferred in ("TQBR", "SPBXM"):
        for item in ticker_matches:
            if getattr(item, "class_code", "") == preferred:
                return str(item.figi), instrument.id, str(getattr(item, "uid", ""))
    return str(ticker_matches[0].figi), instrument.id, str(getattr(ticker_matches[0], "uid", ""))


def build_info_subscription(figis: list[str]) -> Any:
    """Подписка того же соединения на торговые статусы (SPEC-0004: детектор тишины).

    Сервер сразу присылает текущий статус каждого инструмента; лимита на число
    таких подписок нет.
    """
    return MarketDataRequest(
        subscribe_info_request=SubscribeInfoRequest(
            subscription_action=SubscriptionAction.SUBSCRIPTION_ACTION_SUBSCRIBE,
            instruments=[InfoInstrument(instrument_id=figi) for figi in figis],
        )
    )


def build_trades_subscription(figis: list[str]) -> Any:
    """Запрос подписки одного стрима на сделки всех инструментов ``figis``.

    SPEC-0009: одна подписка в одном соединении (до 300 инструментов).
    SPEC-0002 G-2: только биржевые сделки. По умолчанию сервер отдаёт и
    дилерские (``TRADE_SOURCE_ALL``), поэтому источник задаётся явно.
    """
    return MarketDataRequest(
        subscribe_trades_request=SubscribeTradesRequest(
            subscription_action=SubscriptionAction.SUBSCRIPTION_ACTION_SUBSCRIBE,
            instruments=[TradeInstrument(instrument_id=figi) for figi in figis],
            trade_source=TradeSourceType.TRADE_SOURCE_EXCHANGE,
            # SPEC-0007: ОИ фьючерсов приходит в том же стриме при каждом изменении.
            with_open_interest=True,
        )
    )


async def _resolve_figis(
    services: Any,
    instruments: list[Instrument],
    repos: Mapping[str, MarketDataRepository] | None = None,
    iss: IssTapeRepository | None = None,
) -> tuple[dict[str, str], dict[str, str], dict[str, str], list[str]]:
    """FIGI, биржевые тикеры и UID ``{storage_name: …}`` и список ненайденных.

    Справочник фьючерсов запрашивается один раз на все инструменты.
    """
    futures: list[Any] | None = None
    if any(i.type != InstrumentType.SHARE for i in instruments):
        response = await services.instruments.futures(
            instrument_status=_SdkInstrumentStatus.INSTRUMENT_STATUS_BASE
        )
        futures = list(response.instruments)
    resolved: dict[str, str] = {}
    tickers: dict[str, str] = {}
    uids: dict[str, str] = {}
    not_found: list[str] = []
    # SPEC-0011 G-5: лента ISS за P и P−1 читается один раз на все инструменты.
    volumes = roll_mod.LocalVolumes(iss) if iss is not None else None
    for instrument in instruments:
        try:
            repo = repos.get(instrument.storage_name) if repos is not None else None
            figi, ticker, uid = await _resolve_stream_figi(
                services, instrument, futures, repo, iss, volumes
            )
        except InstrumentNotFound as exc:
            logger.warning("%s", exc)
            not_found.append(instrument.storage_name)
            continue
        resolved[instrument.storage_name] = figi
        tickers[instrument.storage_name] = ticker
        if uid:
            uids[instrument.storage_name] = uid
    return resolved, tickers, uids, not_found


def save_uids(
    repos: Mapping[str, MarketDataRepository],
    entries: Iterable[tuple[str, str, str, str | None]],
) -> None:
    """SPEC-0018 G-8: ``(хранилище, secid, uid, figi)`` → ``instrument_uids``.

    ``uid`` у тикера биржи не меняется; если провайдер вернул другой —
    перезапись и ``UID_CHANGED``.
    """
    now = datetime.now(UTC).isoformat()
    for name, secid, uid, figi in entries:
        repo = repos.get(name)
        if repo is None or not secid or not uid:
            continue
        previous = repo.save_uid(secid, uid, figi, now)
        if previous is not None:
            logger.warning("UID_CHANGED %s %s: %s → %s", name, secid, previous, uid)


def save_contract_uids(
    config: AppConfig,
    repos: Mapping[str, MarketDataRepository],
    futures: Mapping[str, FuturesMeta],
) -> None:
    """SPEC-0018 G-8: ``uid`` всех контрактов непрерывных фьючерсов (и истёкших) —
    для баров прошлых дней; справочник уже запрошен для хранилищ контрактов.

    SPEC-0019 G-6: ``uid`` контракта пишется и в его хранилище (ключ ``repos`` —
    тикер контракта), если оно есть, — в том числе в хранилище истёкшего.
    """
    entries: list[tuple[str, str, str, str | None]] = []
    for instrument in config.instruments:
        if not instrument.is_continuous:
            continue
        for meta in roll_mod.contracts_of(instrument, futures.values()):
            if not meta.uid:
                continue
            entries.append((instrument.storage_name, meta.ticker, meta.uid, meta.figi))
            if meta.ticker in repos:
                entries.append((meta.ticker, meta.ticker, meta.uid, meta.figi))
    save_uids(repos, entries)


async def _log_stream_limits(services: Any) -> None:
    """Пишет в лог лимит stream-соединений котировок из тарифа (SPEC-0009)."""
    try:
        tariff = await services.users.get_user_tariff()
    except Exception as exc:  # noqa: BLE001 - лимит справочный, сбор не блокирует
        logger.warning("Не удалось получить тариф T-Invest: %s", exc)
        return
    for limit in getattr(tariff, "stream_limits", None) or []:
        streams = list(getattr(limit, "streams", None) or [])
        if any("MarketDataStream" in name for name in streams):
            logger.info(
                "Лимит stream-соединений котировок: %s (открыто сейчас: %s)",
                limit.limit,
                getattr(limit, "open", "?"),
            )


def make_connection_factory(
    config: AppConfig, repos: Mapping[str, MarketDataRepository] | None = None
) -> ConnectionFactory:
    """Фабрика единственного стрим-соединения для :class:`StreamHub` (SPEC-0009).

    FIGI кэшируются между переподключениями и разрешаются заново только при
    ``resolve=True`` (старт, ролловер непрерывных фьючерсов) — G-4.
    """
    figis: dict[str, str] = {}
    tickers: dict[str, str] = {}
    uids: dict[str, str] = {}
    not_found: list[str] = []
    limits_logged = False

    async def factory(instruments: Sequence[Instrument], resolve: bool) -> HubConnection:
        nonlocal limits_logged
        if not _has_sdk:
            raise RuntimeError(
                "t-tech-investments не установлен; стриминг рыночных данных недоступен"
            )
        client = AsyncClient(config.token)
        services = await client.__aenter__()
        try:
            if not limits_logged:
                await _log_stream_limits(services)
                limits_logged = True
            if resolve or not figis:
                resolved, resolved_tickers, resolved_uids, missing = await _resolve_figis(
                    services,
                    list(instruments),
                    repos,
                    IssTapeRepository(config.storage_root) if repos is not None else None,
                )
                figis.clear()
                figis.update(resolved)
                tickers.clear()
                tickers.update(resolved_tickers)
                uids.clear()
                uids.update(resolved_uids)
                not_found[:] = missing
                if repos is not None:
                    try:  # SPEC-0018 G-8: соответствие secid → uid для баров
                        await asyncio.to_thread(
                            save_uids,
                            repos,
                            [
                                (n, tickers[n], u, figis.get(n))
                                for n, u in uids.items()
                                if n in tickers
                            ],
                        )
                    except Exception as exc:  # noqa: BLE001 - стрим важнее
                        logger.warning("Не удалось сохранить uid инструментов: %s", exc)
            if not figis:
                raise RuntimeError("ни один инструмент не разрешён в FIGI")
            if len(figis) > MAX_SUBSCRIPTIONS_PER_STREAM:
                raise ValueError(
                    f"{len(figis)} инструментов больше лимита подписок одного стрима "
                    f"({MAX_SUBSCRIPTIONS_PER_STREAM})"
                )
            routes: dict[str, str] = {}
            mirrors: dict[str, list[str]] = {}
            for name, figi in figis.items():
                if figi in routes:
                    # SPEC-0014 G-3: активный контракт — и в непрерывный, и в своё хранилище.
                    mirrors.setdefault(routes[figi], []).append(name)
                    continue
                routes[figi] = name
            stream = services.create_market_data_stream()
            stream.subscribe(build_trades_subscription(list(routes)))
            stream.subscribe(build_info_subscription(list(routes)))
        except BaseException:
            # Иначе при каждом повторе открытия стрима утекал бы gRPC-канал.
            await client.__aexit__(None, None, None)  # type: ignore[no-untyped-call]
            raise

        async def teardown() -> None:
            try:
                stream.stop()
            finally:
                await client.__aexit__(None, None, None)  # type: ignore[no-untyped-call]

        return HubConnection(
            stream=stream,
            routes=routes,
            teardown=teardown,
            not_found=list(not_found),
            tickers=dict(tickers),
            uids={uid: name for name, uid in uids.items() if name in routes.values()},
            mirrors=mirrors,
        )

    return factory


async def _run_backfill(
    config: AppConfig, repos: dict[str, MarketDataRepository], **kwargs: Any
) -> None:
    """Запускает ``autoload.run_backfill`` с сервисами SDK, если он установлен."""
    if not _has_sdk:
        await autoload.run_backfill(config, repos, **kwargs)
        return
    sdk_client = AsyncClient(config.token)
    services = await sdk_client.__aenter__()
    try:
        await autoload.run_backfill(
            config,
            repos,
            market_data=services.market_data,
            instruments=services.instruments,
            kind_share=_SdkInstrumentType.INSTRUMENT_TYPE_SHARE,
            kind_futures=_SdkInstrumentType.INSTRUMENT_TYPE_FUTURES,
            # Истёкшие контракты нужны для прошедших дней непрерывных фьючерсов.
            futures_status=_SdkInstrumentStatus.INSTRUMENT_STATUS_ALL,
            **kwargs,
        )
    finally:
        await sdk_client.__aexit__(None, None, None)  # type: ignore[no-untyped-call]


async def run_maintenance(
    config: AppConfig,
    repos: dict[str, MarketDataRepository],
    *,
    gate: Any = None,
    include_today: bool = True,
) -> None:
    """Обслуживание хранилища: догрузка/перекачка дней, архивация и очистка, FINAL.

    Выполняется в фоне при старте (после открытия стрима, без текущего дня —
    SPEC-0011 G-5) и ежесуточно по расписанию ``config.archiver``. Ошибки
    этапов логируются и не прерывают работу коллекторов.
    """
    # SPEC-0012/0013: календарь и пропуски торговых дней — до догрузки, чтобы
    # найденные дни перекачались этим же обслуживанием.
    await refresh_calendar(config)
    # SPEC-0014: контракт дня — после календаря (P по нему) и до догрузки.
    await run_roll_decisions(config, repos)
    try:
        await asyncio.to_thread(
            schedule_mod.mark_calendar_gaps,
            config,
            repos,
            IssTapeRepository(config.storage_root),
            datetime.now(UTC).date(),
        )
    except Exception as exc:  # noqa: BLE001
        logger.error("Ошибка проверки пропусков по календарю: %s", exc)
    logger.info(
        "Проверка автозагрузки/догрузки истории (последние %d дней)",
        config.history_check_days,
    )
    try:
        await _run_backfill(config, repos, gate=gate, include_today=include_today)
    except Exception as exc:  # noqa: BLE001
        logger.error("Ошибка автозагрузки: %s", exc)

    logger.info("Сверка архиватора")
    try:
        await archiver_mod.run_archiver(config, repos)
    except Exception as exc:  # noqa: BLE001
        logger.error("Ошибка сверки архиватора: %s", exc)

    await run_final_check_safely(config, repos)


async def run_roll_decisions(config: AppConfig, repos: Mapping[str, MarketDataRepository]) -> None:
    """SPEC-0014: решения ролла на сегодня и сохранённые дни, перевод истории (G-1, G-4).

    Справочник — с истёкшими контрактами (прошедшие дни). Итоги ISS за P
    подтягиваются по сети — запасной источник, если ленты за P нет. Ошибка не
    роняет обслуживание: без решения действует SPEC-0013.
    """
    continuous = [i for i in config.instruments if i.is_continuous]
    if not continuous or not _has_sdk:
        return
    try:
        sdk_client = AsyncClient(config.token)
        services = await sdk_client.__aenter__()
        try:
            futures = await autoload._fetch_futures_grpc(
                services.instruments, _SdkInstrumentStatus.INSTRUMENT_STATUS_ALL
            )
        finally:
            await sdk_client.__aexit__(None, None, None)  # type: ignore[no-untyped-call]
        iss = IssTapeRepository(config.storage_root)
        today = datetime.now(UTC).date()
        priors = await asyncio.to_thread(
            roll_mod.prior_trading_days, iss, roll_mod.trading_day_of(iss, today)
        )
        try:
            async with aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(ssl=autoload._ssl_context()),
                timeout=aiohttp.ClientTimeout(total=60),
            ) as session:
                for prior in priors:
                    await final_mod._totals(
                        HttpIssClient(session), iss, "forts", prior, datetime.now(MSK).date()
                    )
        except Exception as exc:  # noqa: BLE001 - лента остаётся основным источником
            logger.warning("Итоги ISS за %s для ролла не получены: %s", priors, exc)
        volumes = roll_mod.LocalVolumes(iss)
        for instrument in continuous:
            await asyncio.to_thread(
                roll_mod.update_instrument,
                instrument,
                repos[instrument.storage_name],
                iss,
                futures,
                today,
                volumes,
            )
    except Exception as exc:  # noqa: BLE001
        logger.error("Ошибка решений ролла: %s", exc)


async def refresh_calendar(config: AppConfig) -> None:
    """SPEC-0012: календарь торговых дней ISS обоих рынков (ошибка не роняет обслуживание)."""
    try:
        async with aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(ssl=autoload._ssl_context()),
            timeout=aiohttp.ClientTimeout(total=60),
        ) as session:
            client = HttpIssClient(session)
            iss_repo = IssTapeRepository(config.storage_root)
            await schedule_mod.load_iss_calendar(client, iss_repo)
            await refresh_schedule(config, iss_repo)
            if any(i.type != InstrumentType.SHARE for i in config.instruments):
                today = datetime.now(MSK).date()
                await schedule_mod.check_iss_session_schedule(client, iss_repo, today)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Ошибка загрузки календаря ISS: %s", exc)


async def refresh_schedule(config: AppConfig, iss_repo: IssTapeRepository) -> None:
    """SPEC-0012 этап 2: расписание T-Invest на неделю по расписаниям наших инструментов."""
    if not _has_sdk:
        return
    sdk_client = AsyncClient(config.token)
    services = await sdk_client.__aenter__()
    try:
        exchanges = await _schedule_exchanges(config, services.instruments)
        await schedule_mod.load_tinvest_schedule(
            services.instruments, iss_repo, exchanges, datetime.now(MSK).date()
        )
    except Exception as exc:  # noqa: BLE001 - SPEC-0012 G-2
        logger.warning("Ошибка загрузки расписания T-Invest: %s", exc)
    finally:
        await sdk_client.__aexit__(None, None, None)  # type: ignore[no-untyped-call]


async def _schedule_exchanges(config: AppConfig, instruments_service: Any) -> dict[str, str]:
    """Расписание (поле ``exchange``) каждого рынка — самое частое среди наших инструментов."""
    found: dict[str, Counter[str]] = {"shares": Counter(), "forts": Counter()}
    shares = {i.id for i in config.instruments if i.type == InstrumentType.SHARE}
    if shares:
        response = await instruments_service.shares(
            instrument_status=_SdkInstrumentStatus.INSTRUMENT_STATUS_BASE
        )
        for item in response.instruments:
            if item.ticker in shares and item.class_code == "TQBR" and item.exchange:
                found["shares"][str(item.exchange)] += 1
    futures = [i for i in config.instruments if i.type != InstrumentType.SHARE]
    if futures:
        response = await instruments_service.futures(
            instrument_status=_SdkInstrumentStatus.INSTRUMENT_STATUS_BASE
        )
        for item in response.instruments:
            if item.exchange and any(
                i.is_contract_ticker(item.ticker) or item.ticker == i.id for i in futures
            ):
                found["forts"][str(item.exchange)] += 1
    exchanges: dict[str, str] = {}
    for market, counter in found.items():
        if not counter:
            continue
        exchange, _n = counter.most_common(1)[0]
        if len(counter) > 1:
            logger.warning(
                "Расписания %s различаются: %s — беру %s", market, dict(counter), exchange
            )
        exchanges[market] = exchange
    return exchanges


async def startup_maintenance(
    config: AppConfig,
    repos: dict[str, MarketDataRepository],
    gate: Any,
    lock: asyncio.Lock,
) -> None:
    """Стартовое обслуживание — в фоне, когда стрим уже открыт (SPEC-0011 G-5).

    Перекачка отмеченных дней (бывают сотни) и первая проверка FINAL занимают
    минуты; стрим их не ждёт. Текущий день не дописывается: его пишет стрим, а
    пропущенное до старта дозаливает сверка с ISS (SPEC-0005).
    """
    async with lock:
        await run_maintenance(config, repos, gate=gate, include_today=False)


async def run_final_check_safely(config: AppConfig, repos: dict[str, MarketDataRepository]) -> None:
    logger.info("Проверка FINAL прошедших торговых дней")
    try:
        await _run_final_check(config, repos)
    except Exception as exc:  # noqa: BLE001
        logger.error("Ошибка проверки FINAL: %s", exc)


async def _run_final_check(config: AppConfig, repos: dict[str, MarketDataRepository]) -> None:
    """SPEC-0006: вердикт по прошедшим торговым дням (справочник фьючерсов — через SDK)."""
    futures: dict[str, FuturesMeta] = {}
    if _has_sdk and any(i.type != InstrumentType.SHARE for i in config.instruments):
        sdk_client = AsyncClient(config.token)
        services = await sdk_client.__aenter__()
        try:
            # Истёкшие контракты нужны для прошедших дней непрерывных фьючерсов.
            futures = await autoload._fetch_futures_grpc(
                services.instruments, _SdkInstrumentStatus.INSTRUMENT_STATUS_ALL
            )
        finally:
            await sdk_client.__aexit__(None, None, None)  # type: ignore[no-untyped-call]
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(ssl=autoload._ssl_context()),
        timeout=aiohttp.ClientTimeout(total=120),
    ) as session:
        stats = await final_mod.run_final_check(
            config,
            repos,
            IssTapeRepository(config.storage_root),
            HttpIssClient(session),
            futures,
            datetime.now(MSK).date(),
        )
    logger.info("Проверка FINAL завершена: %s", dict(stats) or "новых торговых дней нет")


async def run_dealer_cleanup(
    config: AppConfig,
    repos: dict[str, MarketDataRepository],
    *,
    gate: Any,
    lock: asyncio.Lock,
) -> None:
    """Однократная чистка хранилища от дилерских сделок (SPEC-0002 G-4).

    Отмечает все сохранённые дни и перекачивает их из архива с биржевым
    фильтром. Работает в фоне параллельно с коллекторами: тысячи файлов при
    лимите архива ~28/мин заняли бы часы. Делит ограничитель темпа с ночным
    обслуживанием и берёт ``lock`` на каждый день, чтобы не пересекаться с
    ним (архиватор пишет Parquet тех же дней).
    """
    for repo in repos.values():
        await asyncio.to_thread(autoload.schedule_dealer_cleanup, repo)
    for attempt in range(1, CLEANUP_MAX_PASSES + 1):
        pending = 0
        for repo in repos.values():
            pending += len(
                await asyncio.to_thread(autoload.refresh_days, config, repo, cleanup=True)
            )
        if not pending:
            logger.info("Фоновая перекачка (чистка SPEC-0002, хранилища SPEC-0014) завершена")
            return
        logger.info("Фоновая перекачка: проход %d, осталось дней %d", attempt, pending)
        try:
            await _run_backfill(config, repos, gate=gate, lock=lock, cleanup=True)
        except Exception as exc:  # noqa: BLE001
            logger.error("Ошибка чистки от дилерских сделок: %s", exc)
        await asyncio.sleep(CLEANUP_RETRY_SEC)
    logger.error(
        "Чистка от дилерских сделок не завершена за %d проходов; продолжится при следующем запуске",
        CLEANUP_MAX_PASSES,
    )


async def run_scheduler(config: AppConfig, job: Callable[[], Awaitable[None]]) -> None:
    """Бесконечно запускает ``job`` ежесуточно в ``run_hour_utc:run_minute_utc`` UTC."""
    while True:
        delay = archiver_mod.seconds_until_next_run(datetime.now(UTC), config.archiver)
        logger.info(
            "Следующее ночное обслуживание через %.0f с (%02d:%02d UTC)",
            delay,
            config.archiver.run_hour_utc,
            config.archiver.run_minute_utc,
        )
        await asyncio.sleep(delay)
        logger.info("Ночное обслуживание: старт")
        await job()


async def fetch_all_futures(config: AppConfig) -> dict[str, FuturesMeta]:
    """Справочник фьючерсов с истёкшими контрактами (SDK); без SDK — пустой."""
    if not _has_sdk or not any(i.type != InstrumentType.SHARE for i in config.instruments):
        return {}
    sdk_client = AsyncClient(config.token)
    services = await sdk_client.__aenter__()
    try:
        return await autoload._fetch_futures_grpc(
            services.instruments, _SdkInstrumentStatus.INSTRUMENT_STATUS_ALL
        )
    finally:
        await sdk_client.__aexit__(None, None, None)  # type: ignore[no-untyped-call]


async def resolve_contract_storages(
    config: AppConfig,
    repos: Mapping[str, MarketDataRepository],
    futures: Mapping[str, FuturesMeta],
    today: date,
) -> list[Instrument]:
    """SPEC-0014 G-3: хранилища контрактов с окнами от первого дня актива по сегодня."""
    first_days: dict[str, date] = {}
    for instrument in config.instruments:
        if instrument.is_continuous and instrument.storage_name in repos:
            have = await asyncio.to_thread(repos[instrument.storage_name].available_days)
            if have:
                first_days[instrument.storage_name] = date.fromisoformat(min(have))
    return contracts_mod.contract_storages(config, futures.values(), first_days, today)


async def retry_storages(
    resolve: Callable[[], Awaitable[list[Instrument]]],
    apply: Callable[[list[Instrument]], Awaitable[None]],
) -> None:
    """SPEC-0019 G-8: хранилища не определены при запуске — повтор в фоне раз в
    :data:`STORAGES_RETRY_SEC` до успеха (а не только ночью); стрим не ждёт."""
    while True:
        await asyncio.sleep(STORAGES_RETRY_SEC)
        try:
            storages = await asyncio.wait_for(resolve(), timeout=STORAGES_TIMEOUT_SEC)
        except ValueError:
            raise  # конфликт с явным futures_contract — ошибка конфига (SPEC-0014 A-8)
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "CONTRACT_WINDOW_RETRY: хранилища не определены (%s), повтор через %.0f мин",
                exc,
                STORAGES_RETRY_SEC / 60,
            )
            continue
        await apply(storages)
        return


def log_task_death(task: asyncio.Task[None]) -> None:
    """SPEC-0008 G-8: фоновая задача, завершившаяся ошибкой, — ERROR в лог сразу.

    Задачи лежат в списке ``background``, поэтому asyncio не напишет
    «exception was never retrieved» до остановки процесса.
    """
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        name = getattr(task.get_coro(), "__qualname__", task.get_name())
        logger.error("BACKGROUND_TASK_FAILED %s: %r", name, exc, exc_info=exc)


async def amain(config: AppConfig) -> int:
    repos: dict[str, MarketDataRepository] = {}
    for instrument in config.instruments:
        repos[instrument.storage_name] = MarketDataRepository(config.storage_root, instrument)

    archive_gate = autoload.archive_gate()
    maintenance_lock = asyncio.Lock()

    collectors = [
        DataCollector(config, instrument, repos[instrument.storage_name])
        for instrument in config.instruments
    ]
    # SPEC-0014 G-3: хранилища ближайших контрактов — до открытия стрима (один запрос
    # справочника); сеть недоступна — без них, повтор в фоне (SPEC-0019 G-8) и ночью.
    storage_collectors: dict[str, DataCollector] = {}
    storage_tasks: list[asyncio.Task[None]] = []
    state: dict[str, AppConfig] = {"config": config}
    #: SPEC-0019: текущие хранилища и их получатели (API, поток баров).
    current_storages: list[Instrument] = []
    storage_sinks: list[Callable[[list[Instrument]], None]] = []

    async def contracts_and_storages() -> list[Instrument]:
        futures = await fetch_all_futures(config)
        storages = await resolve_contract_storages(config, repos, futures, datetime.now(UTC).date())
        for instrument in storages:
            if instrument.storage_name not in repos:
                repos[instrument.storage_name] = MarketDataRepository(
                    config.storage_root, instrument
                )
        try:  # SPEC-0018 G-8, SPEC-0019 G-6: uid контрактов — и в их хранилищах
            await asyncio.to_thread(save_contract_uids, config, repos, futures)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Не удалось сохранить uid контрактов: %s", exc)
        return storages

    storages_failed = False
    try:
        startup_storages = await asyncio.wait_for(
            contracts_and_storages(), timeout=STORAGES_TIMEOUT_SEC
        )
    except ValueError:
        raise  # конфликт с явным futures_contract — ошибка конфига (SPEC-0014 A-8)
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "CONTRACT_WINDOW_RETRY: хранилища не определены (%s), повтор через %.0f мин",
            exc,
            STORAGES_RETRY_SEC / 60,
        )
        startup_storages = []
        storages_failed = any(
            i.is_continuous and config.contracts_of(i) > 0 for i in config.instruments
        )

    # SPEC-0009: одно стрим-соединение на все инструменты (лимит T-Invest — 16).
    # SPEC-0012: режимы и сессии по расписанию — общие для сигналов и сторожа тишины.
    regimes = Regimes(config.signals, IssTapeRepository(config.storage_root))
    hub = StreamHub(
        collectors,
        make_connection_factory(config, repos),
        # SPEC-0004 G-5: тишина считается только внутри сессии по расписанию дня.
        session=lambda instrument, moment: regimes.session(moment, final_mod.market_of(instrument)),
    )
    reconciler: Reconciler | None = None

    async def apply_storages(storages: list[Instrument]) -> None:
        """Репозитории, коллекторы, подписка и сверка для хранилищ контрактов."""
        today = datetime.now(UTC).date()
        extended = contracts_mod.with_storages(config, storages)
        for instrument in storages:
            if instrument.storage_name not in repos:
                repos[instrument.storage_name] = MarketDataRepository(
                    config.storage_root, instrument
                )
            await asyncio.to_thread(
                autoload.schedule_contract_backfill, repos[instrument.storage_name]
            )
        active = [i for i in storages if i.in_window(today)]
        for instrument in active:
            if instrument.storage_name not in storage_collectors:
                collector = DataCollector(config, instrument, repos[instrument.storage_name])
                storage_collectors[instrument.storage_name] = collector
                storage_tasks.append(asyncio.create_task(collector.run()))
        hub.set_collectors([*collectors, *(storage_collectors[i.storage_name] for i in active)])
        if reconciler is not None:
            reconciler.set_config(extended)
        state["config"] = extended
        current_storages[:] = storages
        for sink in storage_sinks:  # SPEC-0019 G-1, G-5: API и поток баров
            sink(storages)
        logger.info(
            "CONTRACT_WINDOW: хранилищ %d, собираются %d (%s)",
            len(storages),
            len(active),
            ", ".join(i.storage_name for i in active),
        )

    await apply_storages(startup_storages)

    engine: SignalEngine | None = None
    signal_tasks: list[Coroutine[Any, Any, None]] = []
    if config.signals.enabled:
        # SPEC-0008: сигналы по объёмам и доставка роботу (Redis Stream cluster.events).
        signal_repo = SignalRepository(config.storage_root)
        # SPEC-0014: сигналы и события качества — только инструменты config.yaml,
        # не хранилища контрактов.
        base_repos = {i.storage_name: repos[i.storage_name] for i in config.instruments}

        def secid_of(name: str) -> str | None:
            return hub.tickers.get(name)

        engine = SignalEngine(
            config,
            base_repos,
            {c.instrument.storage_name: c for c in collectors},
            signal_repo,
            secid_of,
            regimes=regimes,
        )
        for collector in collectors:
            collector.tick_listener = engine.feed  # SPEC-0008 G-2: не блокирует сбор
        publisher = EventPublisher(config, signal_repo, base_repos, secid_of)

        async def signal_norms(eng: SignalEngine = engine) -> None:
            # Нормы — после стартового обслуживания (FINAL-дни), под тем же замком.
            async with maintenance_lock:
                await eng.refresh_norms()

        signal_tasks = [engine.run(), engine.verify_loop(), publisher.run(), signal_norms()]

    if config.bars.stream.enabled:
        # SPEC-0018: поток cluster.bars; только читает SQLite, коллектор не ждёт (G-7).
        by_name = {c.instrument.storage_name: c for c in collectors}

        def watermark(name: str) -> datetime | None:
            # SPEC-0019 G-5: у хранилища в окне — водяной знак его коллектора.
            collector = by_name.get(name) or storage_collectors.get(name)
            return None if collector is None else collector.flushed_through

        bar_stream = BarStream(
            config,
            repos,  # общий словарь: хранилища контрактов добавляются по ходу (SPEC-0019)
            BarsRepository(config.storage_root),
            watermark,
        )
        bar_stream.set_storages(current_storages)
        storage_sinks.append(bar_stream.set_storages)
        signal_tasks.append(bar_stream.run())

    stop_event = asyncio.Event()

    def _on_signal() -> None:
        logger.info("Получен сигнал завершения — останавливаем коллекторы")
        stop_event.set()

    if sys.platform != "win32":
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _on_signal)
            except (NotImplementedError, RuntimeError):  # pragma: no cover
                pass

    collector_tasks = [asyncio.create_task(c.run()) for c in collectors]
    hub_task = asyncio.create_task(hub.run())

    # SPEC-0016: API только для чтения — после коллекторов и хаба (сбор не ждёт);
    # без ключа или при ошибке старта — None, сбор продолжается (G-2, G-5).
    api_server = await api_mod.start_api(
        config,
        {i.storage_name: repos[i.storage_name] for i in config.instruments},
        SignalRepository(config.storage_root),
        engine.detector_status if engine is not None else (lambda _n: DETECTORS_SIGNALS_DISABLED),
    )
    if api_server is not None:  # SPEC-0019 G-1: ключи хранилищ контрактов в API
        server_api = api_server.api
        server_api.set_storages(current_storages, repos)
        storage_sinks.append(lambda storages: server_api.set_storages(storages, repos))

    background_refresh: list[asyncio.Task[None]] = []

    def start_background_refresh() -> None:
        """Фоновая перекачка (чистка SPEC-0002, догрузка хранилищ SPEC-0014) — одна за раз."""
        if background_refresh and not background_refresh[-1].done():
            return
        background_refresh.append(
            asyncio.create_task(
                run_dealer_cleanup(state["config"], repos, gate=archive_gate, lock=maintenance_lock)
            )
        )

    async def nightly() -> None:
        async with maintenance_lock:
            await run_maintenance(state["config"], repos, gate=archive_gate)
            regimes.clear()  # расписание на новые дни загружено обслуживанием
            if engine is not None:  # SPEC-0008: нормы по новым FINAL-дням и сводка за сутки
                await engine.refresh_norms()
                await engine.log_daily_stats(datetime.now(UTC).date() - timedelta(days=1))
            if api_server is not None:  # SPEC-0016: окно норм сдвинулось
                api_server.invalidate_baseline()
        # SPEC-0014: окна хранилищ контрактов сдвигаются (экспирация, новый контракт).
        try:
            storages = await contracts_and_storages()
            await apply_storages(storages)
            start_background_refresh()
        except Exception as exc:  # noqa: BLE001
            logger.error("Ошибка обновления хранилищ контрактов: %s", exc)
        # Активный контракт непрерывного фьючерса мог смениться (экспирация).
        if any(c.instrument.is_continuous for c in collectors):
            hub.request_reconnect(resolve=True)

    scheduler_task = asyncio.create_task(run_scheduler(config, nightly))
    start_background_refresh()

    async def storages_found(storages: list[Instrument]) -> None:
        """SPEC-0019 G-8: хранилища после повтора — коллекторы, подписка, API, поток."""
        await apply_storages(storages)
        start_background_refresh()
        hub.request_reconnect(resolve=True)  # FIGI новых хранилищ в подписку

    background = [
        hub_task,
        scheduler_task,
        asyncio.create_task(
            startup_maintenance(state["config"], repos, archive_gate, maintenance_lock)
        ),
        *(asyncio.create_task(task) for task in signal_tasks),
    ]
    if storages_failed:
        background.append(
            asyncio.create_task(retry_storages(contracts_and_storages, storages_found))
        )
    if config.iss.enabled:
        # SPEC-0003: лента Мосбиржи — источник номеров сделок и ОИ по сделкам.
        iss_repo = IssTapeRepository(config.storage_root)
        iss_collector = IssCollector(config, iss_repo)
        background.append(asyncio.create_task(iss_collector.run()))

        # SPEC-0005: сверка стрима с лентой ISS и дозаливка.
        def blocked(name: str) -> bool:
            collector = next(
                (c for c in [*collectors, *storage_collectors.values()]
                 if c.instrument.storage_name == name),
                None,
            )  # fmt: skip
            if collector is None:  # хранилище вне окна: стрим в него не пишет
                return False
            quality = collector.quality
            return quality.is_active(REASON_BACKLOG) or quality.is_active(REASON_WRITE_FAILURE)

        reconciler = Reconciler(
            state["config"],
            repos,
            iss_repo,
            lambda instrument: (
                hub.tickers.get(instrument.storage_name)
                or (instrument.id if instrument.is_contract_storage else None)
            ),
            is_blocked=blocked,
        )
        background.append(asyncio.create_task(reconciler.run()))

    for task in background:
        task.add_done_callback(log_task_death)

    try:
        await stop_event.wait()
    finally:
        logger.info("Запрошено корректное завершение; сбрасываем накопленные тики в SQLite")
        if api_server is not None:  # SPEC-0016: сначала перестаём принимать запросы
            await api_server.stop()
        await hub.shutdown()
        # Сначала останавливаем стрим, затем коллекторы дописывают свои очереди.
        for task in [*background, *background_refresh]:
            task.cancel()
        await asyncio.gather(*background, *background_refresh, return_exceptions=True)
        for task in [*collector_tasks, *storage_tasks]:
            task.cancel()
        await asyncio.gather(*collector_tasks, *storage_tasks, return_exceptions=True)
        for collector in [*collectors, *storage_collectors.values()]:
            await collector.shutdown()
        logger.info("Все коллекторы опустошены; соединения с БД закрыты")
    return 0


def prevent_idle_sleep(config: AppConfig) -> subprocess.Popen[bytes] | None:
    """SPEC-0010: на macOS запрещает сон по простою, пока жив этот процесс.

    Пока Mac спит, сбор стоит целиком (2026-10-13: сон 08:08–08:21 МСК).
    ``caffeinate -i -w <pid>`` держит запрет ровно до выхода процесса, даже
    при аварийном завершении. Закрытие крышки ноутбука это не отменяет.
    """
    if sys.platform != "darwin" or not config.keep_awake:
        return None
    binary = shutil.which("caffeinate")
    if binary is None:
        logger.warning("caffeinate не найден — Mac может уснуть и остановить сбор")
        return None
    try:
        proc = subprocess.Popen([binary, "-i", "-w", str(os.getpid())])
    except OSError as exc:
        logger.warning("Не удалось запретить сон (caffeinate): %s", exc)
        return None
    logger.info("Сон по простою запрещён, пока работает процесс (caffeinate, PID %d)", proc.pid)
    return proc


def main() -> int:
    setup_logging()  # до разбора конфига — только stdout
    config_path = Path("config.local.yaml") if Path("config.local.yaml").exists() else CONFIG_PATH
    config = AppConfig.from_yaml(config_path)
    setup_logging(config.log)  # SPEC-0015: файл с суточной ротацией
    prevent_idle_sleep(config)
    if not config.token or config.token == "your-token-here":
        logger.warning(
            "Не задан API-токен — стриминг не заработает. "
            "Поместите токен в config.local.yaml (git-ignored) или "
            "оставьте заглушку в config.yaml.",
        )
    try:
        return asyncio.run(amain(config))
    except KeyboardInterrupt:  # pragma: no cover
        logger.info("Прервано пользователем")
        return 0


if __name__ == "__main__":
    sys.exit(main())
