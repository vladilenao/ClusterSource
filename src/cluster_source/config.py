"""Загрузка конфигурации и доменная модель ClusterSource."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date
from enum import StrEnum
from pathlib import Path
from typing import Any

import yaml

from cluster_source.cluster_bars import POC_TIE_RULES, TF_MINUTES, BarParams

#: Буквенные коды месяцев экспирации фьючерсов MOEX (F = январь … Z = декабрь).
FUTURES_MONTH_CODES = "FGHJKMNQUVXZ"


class Direction(StrEnum):
    """Направление агрессора сделки в хранилище."""

    BUY = "BUY"
    SELL = "SELL"
    #: Сделка без агрессора (аукцион, UNSPECIFIED у провайдера). Не входит
    #: ни в buy_volume, ни в sell_volume footprint.
    UNKNOWN = "UNKNOWN"


_BUY_VALUES = frozenset({"1", "BUY", "TRADE_DIRECTION_BUY"})
_SELL_VALUES = frozenset({"2", "SELL", "TRADE_DIRECTION_SELL"})


def parse_direction(raw: object) -> Direction:
    """Приводит направление из любого источника (SDK enum, REST, CSV) к :class:`Direction`."""
    value = str(raw if raw is not None else "").strip().upper()
    if value in _BUY_VALUES:
        return Direction.BUY
    if value in _SELL_VALUES:
        return Direction.SELL
    return Direction.UNKNOWN


class TradeSource(StrEnum):
    """Источник обезличенной сделки у T-Invest (SPEC-0002)."""

    EXCHANGE = "EXCHANGE"
    #: Внутренний рынок Т-Банка (дилерские сессии): в хранилище не попадает.
    DEALER = "DEALER"
    #: Источник не указан (UNSPECIFIED, нет поля или колонки).
    UNSPECIFIED = "UNSPECIFIED"
    #: Любое другое явное значение (например, ``TRADE_SOURCE_ALL``).
    OTHER = "OTHER"


_EXCHANGE_SOURCES = frozenset({"1", "EXCHANGE", "TRADE_SOURCE_EXCHANGE"})
_DEALER_SOURCES = frozenset({"2", "DEALER", "TRADE_SOURCE_DEALER"})
_UNSPECIFIED_SOURCES = frozenset({"", "0", "UNSPECIFIED", "TRADE_SOURCE_UNSPECIFIED"})


def parse_trade_source(raw: object) -> TradeSource:
    """Приводит источник сделки (SDK enum, REST, CSV архива) к :class:`TradeSource`."""
    value = str(raw if raw is not None else "").strip().upper()
    if value in _EXCHANGE_SOURCES:
        return TradeSource.EXCHANGE
    if value in _DEALER_SOURCES:
        return TradeSource.DEALER
    if value in _UNSPECIFIED_SOURCES:
        return TradeSource.UNSPECIFIED
    return TradeSource.OTHER


def is_exchange_trade(raw_source: object) -> bool:
    """Можно ли сохранить сделку с таким источником.

    SPEC-0002 G-1/G-3: сохраняются только биржевые сделки. Неуказанный
    источник принимается — биржевой фильтр стоит в самом запросе к
    источнику (G-2); любое явное небиржевое значение отбрасывается.
    """
    return parse_trade_source(raw_source) in (TradeSource.EXCHANGE, TradeSource.UNSPECIFIED)


class InstrumentType(StrEnum):
    SHARE = "share"
    FUTURES_CONTRACT = "futures_contract"
    CONTINUOUS_FUTURES = "continuous_futures"


@dataclass(frozen=True)
class Instrument:
    """Один инструмент для мониторинга, разобранный из config.yaml."""

    id: str
    type: InstrumentType
    tick_size: float
    lot_size: int
    #: SPEC-0014: число хранимых ближайших контрактов (``continuous_futures``);
    #: ``None`` — общий ``AppConfig.futures_contracts``.
    contracts: int | None = None
    #: SPEC-0014: хранилище контракта, порождённое непрерывным фьючерсом ``underlying``
    #: (его ``id``); ``window`` — дни, когда контракт среди ближайших (включительно).
    underlying: str | None = None
    window: tuple[date, date] | None = None

    @property
    def is_contract_storage(self) -> bool:
        """Хранилище контракта непрерывного фьючерса (SPEC-0014), не из config.yaml."""
        return self.underlying is not None

    def in_window(self, day: date) -> bool:
        """День в окне хранилища контракта; у остальных инструментов — всегда."""
        return self.window is None or self.window[0] <= day <= self.window[1]

    @property
    def is_continuous(self) -> bool:
        return self.type == InstrumentType.CONTINUOUS_FUTURES

    @property
    def storage_name(self) -> str:
        """Каталог/ключ, под которым сохраняются данные этого инструмента.

        Непрерывные фьючерсы хранятся под общим непрерывным ключом, чтобы
        избежать дыр на границах контрактов, например ``Si_CONTINUOUS``.
        """
        if self.is_continuous:
            return f"{self.id}_CONTINUOUS"
        return self.id

    def is_contract_ticker(self, ticker: str) -> bool:
        """True, если ``ticker`` — контракт этого непрерывного фьючерса.

        Контракт MOEX — ``{id}{код месяца}{год}``, например ``SiZ6`` для ``Si``.
        Простой префикс недостаточен: он путает базовые активы с общим началом.
        """
        pattern = rf"{re.escape(self.id)}[{FUTURES_MONTH_CODES}]\d{{1,2}}"
        return re.fullmatch(pattern, ticker) is not None


@dataclass(frozen=True)
class FuturesMeta:
    """Минимальный дескриптор фьючерсного контракта из справочника провайдера."""

    ticker: str
    class_code: str
    expiration: date
    figi: str = ""
    #: Последний день торгов (``last_trade_date``); раньше ``expiration`` на день и
    #: больше (SPEC-0013).
    last_trade: date | None = None
    #: T-Invest ``instrument_uid`` (SPEC-0018 G-8); пусто — неизвестен.
    uid: str = ""

    @property
    def active_until(self) -> date:
        """Последний день, когда контракт активен для склейки (SPEC-0013 G-1)."""
        return self.last_trade if self.last_trade is not None else self.expiration


def nearest_contract(
    instrument: Instrument, futures: Iterable[FuturesMeta], day: date
) -> FuturesMeta | None:
    """Контракт непрерывного фьючерса, активный в ``day``.

    Активным считается контракт этого базового актива с ближайшим последним
    днём торгов (``last_trade_date``) в ``day`` или позже — не дата исполнения:
    между ними контракт уже не торгуется (SPEC-0013 G-1). ``None``, если такого
    контракта нет. Одно правило для стрима, догрузки, FINAL и сверки.
    """
    eligible = [
        m for m in futures if instrument.is_contract_ticker(m.ticker) and m.active_until >= day
    ]
    if not eligible:
        return None
    return min(eligible, key=lambda m: m.active_until)


@dataclass(frozen=True)
class BatchConfig:
    flush_interval_sec: float = 5.0
    batch_size: int = 1000


@dataclass(frozen=True)
class ArchiverConfig:
    run_hour_utc: int = 0
    run_minute_utc: int = 5


@dataclass(frozen=True)
class IssConfig:
    """Сбор ленты Мосбиржи из ISS (SPEC-0003)."""

    enabled: bool = True
    poll_interval_sec: float = 60.0


@dataclass(frozen=True)
class LogConfig:
    """Лог процесса: каталог и срок хранения прошедших дней (SPEC-0015)."""

    dir: Path = Path("logs")
    retention_days: int = 180


@dataclass(frozen=True)
class ApiConfig:
    """REST API только для чтения для UI (SPEC-0016). Адрес всегда ``127.0.0.1``;
    ключ — только переменная окружения ``CLUSTER_SOURCE_API_TOKEN``."""

    enabled: bool = False
    port: int = 8103

    @classmethod
    def from_raw(cls, raw: dict[str, Any]) -> ApiConfig:
        port = int(raw.get("port", 8103))
        if not 1 <= port <= 65535:
            raise ValueError(f"api.port: {port} — вне 1…65535")
        return cls(enabled=bool(raw.get("enabled", False)), port=port)


@dataclass(frozen=True)
class BarsStreamConfig:
    """Поток ``cluster.bars`` в Redis (SPEC-0018). Соединение — ``signals.redis``;
    эти параметры не входят в правило версии классификатора (SPEC-0017 G-6)."""

    enabled: bool = False
    stream: str = "cluster.bars"
    retention_days: int = 7
    #: Инструменты потока по ``id`` из ``tickers``; пусто — все.
    instruments: tuple[str, ...] = ()
    #: Запас на доставку последних сделок бара стримом (G-6).
    settle_sec: float = 2.0
    catch_up_hours: float = 24.0
    final_horizon_days: float = 3.0

    @classmethod
    def from_raw(cls, raw: dict[str, Any]) -> BarsStreamConfig:
        stream = str(raw.get("stream", "cluster.bars")).strip()
        if not stream:
            raise ValueError("bars.stream.stream: пустое имя потока")
        out = cls(
            enabled=bool(raw.get("enabled", False)),
            stream=stream,
            retention_days=int(raw.get("retention_days", 7)),
            instruments=tuple(str(i) for i in raw.get("instruments", ()) or ()),
            settle_sec=float(raw.get("settle_sec", 2.0)),
            catch_up_hours=float(raw.get("catch_up_hours", 24.0)),
            final_horizon_days=float(raw.get("final_horizon_days", 3.0)),
        )
        if out.retention_days < 1:
            raise ValueError(f"bars.stream.retention_days: {out.retention_days} — не меньше 1")
        for name in ("settle_sec", "catch_up_hours", "final_horizon_days"):
            if getattr(out, name) < 0:
                raise ValueError(f"bars.stream.{name}: не может быть < 0")
        return out


@dataclass(frozen=True)
class BarsConfig:
    """Кластерные бары и классификатор (SPEC-0017). Любая правка правил или
    параметров, кроме ``timeframes``, — новая ``classifier_version`` (G-6)."""

    classifier_version: str = "bars-v1"
    timeframes: tuple[str, ...] = ("5m", "15m", "1h")
    level_step_ticks: int = 1
    #: Шаг уровней по ``id`` инструмента из ``tickers`` (важнее ``level_step_ticks``).
    level_step_ticks_by_instrument: dict[str, int] = field(default_factory=dict)
    min_body_levels: int = 1
    super_min_gap_levels: int = 1
    poc_tie: str = "nearest_to_body"
    stream: BarsStreamConfig = field(default_factory=BarsStreamConfig)

    def step_for(self, instrument_id: str) -> int:
        """Шаг уровней инструмента в тиках."""
        return self.level_step_ticks_by_instrument.get(instrument_id, self.level_step_ticks)

    def step_of(self, instrument: Instrument) -> int:
        """Шаг уровней хранилища: у хранилища контракта — шаг актива, чтобы бар
        ``SiH7`` и бар ``Si_CONTINUOUS`` давали одну метку (SPEC-0019 G-2)."""
        return self.step_for(instrument.underlying or instrument.id)

    @property
    def params(self) -> BarParams:
        return BarParams(
            min_body_levels=self.min_body_levels,
            super_min_gap_levels=self.super_min_gap_levels,
            poc_tie=self.poc_tie,
        )

    @classmethod
    def from_raw(cls, raw: dict[str, Any]) -> BarsConfig:
        version = str(raw.get("classifier_version", "bars-v1")).strip()
        if not version:
            raise ValueError("bars.classifier_version: пустая версия")
        timeframes = tuple(str(tf) for tf in raw.get("timeframes", ("5m", "15m", "1h")))
        if not timeframes:
            raise ValueError("bars.timeframes: нужен хотя бы один таймфрейм")
        if unknown := [tf for tf in timeframes if tf not in TF_MINUTES]:
            raise ValueError(
                f"bars.timeframes: {', '.join(unknown)} — допустимы {', '.join(TF_MINUTES)}"
            )
        step = int(raw.get("level_step_ticks", 1))
        by_instrument = {
            str(k): int(v) for k, v in (raw.get("level_step_ticks_by_instrument") or {}).items()
        }
        for where, value in [("level_step_ticks", step)] + [
            (f"level_step_ticks_by_instrument.{k}", v) for k, v in by_instrument.items()
        ]:
            if value < 1:
                raise ValueError(f"bars.{where}: {value} — шаг уровней не меньше 1 тика")
        min_body = int(raw.get("min_body_levels", 1))
        if min_body < 1:
            raise ValueError(f"bars.min_body_levels: {min_body} — не меньше 1")
        min_gap = int(raw.get("super_min_gap_levels", 1))
        if min_gap < 0:
            raise ValueError(f"bars.super_min_gap_levels: {min_gap} — не меньше 0")
        poc_tie = str(raw.get("poc_tie", "nearest_to_body"))
        if poc_tie not in POC_TIE_RULES:
            raise ValueError(f"bars.poc_tie: {poc_tie!r} — допустимо {', '.join(POC_TIE_RULES)}")
        return cls(
            classifier_version=version,
            timeframes=timeframes,
            level_step_ticks=step,
            level_step_ticks_by_instrument=by_instrument,
            min_body_levels=min_body,
            super_min_gap_levels=min_gap,
            poc_tie=poc_tie,
            stream=BarsStreamConfig.from_raw(raw.get("stream", {}) or {}),
        )


@dataclass(frozen=True)
class RedisConfig:
    """Redis робота для событий ClusterSource (SPEC-0008). Пароль — только из
    переменной окружения ``CLUSTER_SOURCE_REDIS_PASSWORD``."""

    host: str = "127.0.0.1"
    port: int = 6379
    db: int = 0
    stream: str = "cluster.events"
    retention_days: int = 90


#: Режимы торгов по рынкам: ``[начало, конец)`` МСК, ``HH:MM`` (SPEC-0008, SPEC-0012).
#: Границы сессий одинаковы у акций и фьючерсов: утро (с аукционом открытия
#: 06:50) до 09:00, основная до 19:00, вечерняя до конца дня — по расписанию
#: T-Invest, ISS ``session_schedule`` и меткам сессий ленты ISS 13.10. Суббота и
#: воскресенье — ``weekend``.
DEFAULT_REGIMES: dict[str, dict[str, tuple[str, str]]] = {
    "shares": {
        "morning": ("06:50", "09:00"),
        "main": ("09:00", "19:00"),
        "evening": ("19:00", "24:00"),
    },
    "forts": {
        "morning": ("06:50", "09:00"),
        "main": ("09:00", "19:00"),
        "evening": ("19:00", "24:00"),
    },
}


#: SPEC-0008 G-7: бюджет частоты по умолчанию — до 10 сигналов на инструмент в день.
DEFAULT_DAILY_BUDGET: dict[str, float | None] = {
    "large_aggressor": 3.0,
    "volume_spike": 3.0,
    "stacked_imbalance": 3.0,
    "absorption": 1.0,
}


@dataclass(frozen=True)
class SignalsConfig:
    """Сигналы по объёмам и их доставка роботу (SPEC-0008)."""

    enabled: bool = False
    redis: RedisConfig = field(default_factory=RedisConfig)
    verify_deadline_min: float = 20.0
    baseline_days: int = 20
    baseline_min_days: int = 5
    #: Пороги по прогону 14.10 (SPEC-0008, 2026-10-15): ~2 450 сигналов в день вместо 11 800.
    large_aggressor_percentile: float = 99.97
    volume_spike_ratio: float = 5.0
    volume_spike_percentile: float = 99.0
    #: Этап 2 (класс ``level``): бар, дисбаланс и поглощение.
    level_bar_minutes: int = 5
    stacked_ratio: float = 3.0
    stacked_levels: int = 5
    stacked_level_percentile: float = 50.0
    absorption_percentile: float = 99.0
    absorption_close_ticks: int = 2
    #: SPEC-0008 G-7: сигналов детектора в среднем на торговый день окна норм
    #: (``None`` — без бюджета); порог поднимается, пока находок не больше бюджета.
    daily_budget: dict[str, float | None] = field(
        default_factory=lambda: dict(DEFAULT_DAILY_BUDGET)
    )
    regimes: dict[str, dict[str, tuple[str, str]]] = field(
        default_factory=lambda: {m: dict(r) for m, r in DEFAULT_REGIMES.items()}
    )

    @classmethod
    def from_raw(cls, raw: dict[str, Any]) -> SignalsConfig:
        redis_raw = raw.get("redis", {}) or {}
        regimes = {m: dict(r) for m, r in DEFAULT_REGIMES.items()}
        budget: dict[str, float | None] = dict(DEFAULT_DAILY_BUDGET)
        for name, value in (raw.get("daily_budget", {}) or {}).items():
            if name not in DEFAULT_DAILY_BUDGET:
                raise ValueError(f"signals.daily_budget: неизвестный детектор {name!r}")
            budget[name] = None if value is None else float(value)
            if value is not None and float(value) < 0:
                raise ValueError(f"signals.daily_budget.{name}: бюджет не может быть < 0")
        for market, items in (raw.get("regimes", {}) or {}).items():
            regimes[market] = {name: (str(v[0]), str(v[1])) for name, v in items.items()}
        return cls(
            enabled=bool(raw.get("enabled", False)),
            redis=RedisConfig(
                host=str(redis_raw.get("host", "127.0.0.1")),
                port=int(redis_raw.get("port", 6379)),
                db=int(redis_raw.get("db", 0)),
                stream=str(redis_raw.get("stream", "cluster.events")),
                retention_days=int(redis_raw.get("retention_days", 90)),
            ),
            verify_deadline_min=float(raw.get("verify_deadline_min", 20.0)),
            baseline_days=int(raw.get("baseline_days", 20)),
            baseline_min_days=int(raw.get("baseline_min_days", 5)),
            large_aggressor_percentile=float(raw.get("large_aggressor_percentile", 99.97)),
            volume_spike_ratio=float(raw.get("volume_spike_ratio", 5.0)),
            volume_spike_percentile=float(raw.get("volume_spike_percentile", 99.0)),
            level_bar_minutes=int(raw.get("level_bar_minutes", 5)),
            stacked_ratio=float(raw.get("stacked_ratio", 3.0)),
            stacked_levels=int(raw.get("stacked_levels", 5)),
            stacked_level_percentile=float(raw.get("stacked_level_percentile", 50.0)),
            absorption_percentile=float(raw.get("absorption_percentile", 99.0)),
            absorption_close_ticks=int(raw.get("absorption_close_ticks", 2)),
            daily_budget=budget,
            regimes=regimes,
        )


@dataclass(frozen=True)
class AppConfig:
    token: str
    data_dir: Path
    batch: BatchConfig = field(default_factory=BatchConfig)
    archiver: ArchiverConfig = field(default_factory=ArchiverConfig)
    iss: IssConfig = field(default_factory=IssConfig)
    #: SPEC-0010: на macOS не давать системе засыпать по простою, пока жив процесс.
    keep_awake: bool = True
    history_check_days: int = 14
    instruments: list[Instrument] = field(default_factory=list)
    signals: SignalsConfig = field(default_factory=SignalsConfig)
    #: SPEC-0014: сколько ближайших контрактов непрерывного фьючерса хранить отдельно
    #: (0 — не хранить); ``contracts`` инструмента важнее.
    futures_contracts: int = 2
    log: LogConfig = field(default_factory=LogConfig)
    #: SPEC-0016: локальный REST API только для чтения (по умолчанию выключен).
    api: ApiConfig = field(default_factory=ApiConfig)
    #: SPEC-0017: кластерные бары и классификатор.
    bars: BarsConfig = field(default_factory=BarsConfig)

    def contracts_of(self, instrument: Instrument) -> int:
        """Число хранимых контрактов актива (SPEC-0014)."""
        if instrument.contracts is not None:
            return instrument.contracts
        return self.futures_contracts

    @classmethod
    def from_yaml(cls, path: str | Path, token: str | None = None) -> AppConfig:
        """Разобрать файл ``config.yaml`` в :class:`AppConfig`.

        ``token`` может быть передан явно (например, из переменной окружения)
        и тогда переопределяет значение из YAML-файла.
        """
        path = Path(path)
        with path.open("r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}

        token_value = "your-token-here"
        if token is not None:
            token_value = token
        else:
            token_value = raw.get("TOKEN", raw.get("token", ""))

        instruments = [
            Instrument(
                id=item["id"],
                type=InstrumentType(item["type"]),
                tick_size=float(item.get("tick_size", 0.01)),
                lot_size=int(item.get("lot_size", 1)),
                contracts=int(item["contracts"]) if item.get("contracts") is not None else None,
            )
            for item in raw.get("tickers", [])
        ]
        futures_contracts = int(raw.get("futures_contracts", 2))
        for value, where in [(futures_contracts, "futures_contracts")] + [
            (i.contracts, f"tickers.{i.id}.contracts")
            for i in instruments
            if i.contracts is not None
        ]:
            # SPEC-0014: 1 — нельзя, активный контракт бывает вторым ближайшим.
            if value is not None and (value < 0 or value == 1):
                raise ValueError(f"{where}: {value} — допустимо 0 или не меньше 2 (SPEC-0014)")

        batch_raw = raw.get("batch", {})
        arch_raw = raw.get("archiver", {})
        iss_raw = raw.get("iss", {})
        log_raw = raw.get("log", {}) or {}
        retention_days = int(log_raw.get("retention_days", 180))
        if retention_days < 1:
            raise ValueError(f"log.retention_days должен быть ≥ 1, задано {retention_days}")

        bars = BarsConfig.from_raw(raw.get("bars", {}) or {})
        known_ids = {i.id for i in instruments}
        if unknown_ids := sorted(set(bars.level_step_ticks_by_instrument) - known_ids):
            raise ValueError(
                f"bars.level_step_ticks_by_instrument: нет в tickers — {', '.join(unknown_ids)}"
            )
        if unknown_ids := sorted(set(bars.stream.instruments) - known_ids):
            raise ValueError(f"bars.stream.instruments: нет в tickers — {', '.join(unknown_ids)}")

        return cls(
            token=token_value,
            data_dir=Path(raw.get("data_dir", "data")),
            batch=BatchConfig(
                flush_interval_sec=float(batch_raw.get("flush_interval_sec", 5.0)),
                batch_size=int(batch_raw.get("batch_size", 1000)),
            ),
            archiver=ArchiverConfig(
                run_hour_utc=int(arch_raw.get("run_hour_utc", 0)),
                run_minute_utc=int(arch_raw.get("run_minute_utc", 5)),
            ),
            iss=IssConfig(
                enabled=bool(iss_raw.get("enabled", True)),
                poll_interval_sec=float(iss_raw.get("poll_interval_sec", 60.0)),
            ),
            history_check_days=int(raw.get("history_check_days", 14)),
            keep_awake=bool(raw.get("keep_awake", True)),
            instruments=instruments,
            signals=SignalsConfig.from_raw(raw.get("signals", {}) or {}),
            futures_contracts=futures_contracts,
            log=LogConfig(dir=Path(str(log_raw.get("dir", "logs"))), retention_days=retention_days),
            api=ApiConfig.from_raw(raw.get("api", {}) or {}),
            bars=bars,
        )

    @property
    def storage_root(self) -> Path:
        return self.data_dir / "history"
