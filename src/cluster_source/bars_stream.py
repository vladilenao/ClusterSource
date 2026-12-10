"""Поток кластерных баров ``cluster.bars`` в Redis (SPEC-0018).

Фоновая задача ``amain`` (``bars.stream.enabled``). Бар строится из хранилища
тем же :func:`reader.get_cluster_bars_multi`, что и ``/api/v1/bars``, и
сериализуется :func:`cluster_bars.bar_resource` (G-1). Коллектор ничего не
отдаёт потоку: задача только читает SQLite (WAL), поэтому ни её ошибки, ни
недоступный Redis сбор не задерживают (G-7).

* **preliminary** — раз в секунду: бар готов, когда водяной знак записи
  коллектора ``flushed_through`` ≥ закрытие бара + ``settle_sec`` (G-6);
* **final** — раз в 30 с: бар ``final`` по правилу SPEC-0017
  (``open_time + tf ≤ verified_until`` или день ``FINAL``, G-3);
* записи и курсоры ``prelim:{ticker}:{tf}`` / ``final:{ticker}:{tf}`` — одной
  транзакцией в outbox ``_bars.sqlite3``; outbox → ``XADD`` — общий
  :class:`OutboxPublisher` (G-5).
"""

from __future__ import annotations

import asyncio
import logging
import statistics
from collections import Counter, defaultdict
from collections.abc import Callable, Coroutine, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any

from cluster_source import cluster_bars as cb
from cluster_source import reader
from cluster_source.config import AppConfig, Instrument
from cluster_source.database import BarsRepository, MarketDataRepository
from cluster_source.signals import events as ev
from cluster_source.signals.publisher import OutboxPublisher, RedisLike, redis_client

logger = logging.getLogger(__name__)

PASS_INTERVAL_SEC = 1.0
FINAL_EVERY = timedelta(seconds=30)
#: SPEC-0018 G-6: дольше — ``BARS_LATE``.
LATE_SEC = 15.0
LOG_ERROR_EVERY = timedelta(minutes=1)
RESTART_DELAY_SEC = 1.0
PRELIM = "prelim"
FINAL = "final"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

Rows = dict[str, list[dict[str, object]]]
#: Результат инструмента за проход: записи и курсоры (пишутся одной транзакцией).
Batch = tuple[list[ev.Event], dict[str, str]]


def stream_names(
    config: AppConfig, storages: Iterable[Instrument], today: date
) -> tuple[list[str], list[str]]:
    """Хранилища в потоке: ``(preliminary, final)`` (SPEC-0019 G-4, G-5).

    Инструменты ``config.yaml`` (с фильтром ``bars.stream.instruments`` по ``id``);
    непрерывный фьючерс с хранилищами контрактов (N ≥ 2) сам в поток не идёт —
    вместо него его хранилища: ``preliminary`` — окно содержит ``today``,
    ``final`` — ещё и окно, кончившееся не раньше ``final_horizon_days`` назад.
    Так на один ``uid`` приходится одна запись (G-4). ``contracts: 0`` —
    непрерывный ряд, как в SPEC-0018.
    """
    settings = config.bars.stream
    only = set(settings.instruments)
    horizon = today - timedelta(days=settings.final_horizon_days)
    prelim: list[str] = []
    final: list[str] = []
    own: dict[str, list[Instrument]] = defaultdict(list)
    for storage in storages:
        if storage.underlying is not None:
            own[storage.underlying].append(storage)
    for instrument in config.instruments:
        if instrument.is_contract_storage or (only and instrument.id not in only):
            continue
        # SPEC-0019 G-4: актив с хранилищами — только хранилища (даже пока они не
        # определены, G-8): иначе у активного контракта две записи на uid.
        if instrument.is_continuous and config.contracts_of(instrument) > 0:
            for storage in own.get(instrument.id, []):
                window = storage.window
                if window is None or window[0] <= today and window[1] >= horizon:
                    final.append(storage.storage_name)
                    if storage.in_window(today):
                        prelim.append(storage.storage_name)
            continue
        prelim.append(instrument.storage_name)
        final.append(instrument.storage_name)
    return prelim, final


def floor_tf(moment: datetime, tf: str) -> datetime:
    """Начало бара ``tf``, в который попадает ``moment`` (сетка от эпохи, SPEC-0017 G-4)."""
    span = timedelta(minutes=cb.TF_MINUTES[tf])
    return EPOCH + ((moment - EPOCH) // span) * span


@dataclass
class _DayStats:
    """Сводка ``BARS_STATS`` за UTC-день."""

    day: date
    counts: Counter[tuple[str, str]] = field(default_factory=Counter)
    latencies: list[float] = field(default_factory=list)
    none: int = 0
    not_ok: int = 0


class BarStream:
    """Бары → outbox ``_bars.sqlite3`` → Redis Stream ``cluster.bars``."""

    def __init__(
        self,
        config: AppConfig,
        repos: Mapping[str, MarketDataRepository],
        bars_repo: BarsRepository,
        watermark: Callable[[str], datetime | None],
        client_factory: Callable[[], RedisLike] | None = None,
        *,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._config = config
        self._settings = config.bars.stream
        #: SPEC-0019 G-4, G-5: состав потока — :func:`stream_names` на каждом проходе.
        self._storages: list[Instrument] = []
        self._composition: tuple[tuple[str, ...], tuple[str, ...]] | None = None
        self._repos = repos
        self._repo = bars_repo
        self._watermark = watermark
        self._tfs = config.bars.timeframes
        self._factory = client_factory or (lambda: redis_client(config))
        self._client: RedisLike | None = None
        self._now = now
        self._outbox = OutboxPublisher(
            bars_repo,
            self._settings.stream,
            self._settings.retention_days,
            self._get_client,
            now=lambda: self._now(),
            failure_marker="BARS_PUBLISH_FAILED",
        )
        self._last_final: datetime | None = None
        self._meta: dict[str, str] = {}
        self._last_error_log: dict[str, datetime] = {}
        self._stats: _DayStats | None = None

    def set_storages(self, storages: Iterable[Instrument]) -> None:
        """SPEC-0019 G-5: хранилища контрактов (старт, ночь, повтор G-8); их
        репозитории — в общем ``repos`` процесса."""
        self._storages = list(storages)

    def names(self, kind: str) -> list[str]:
        """Хранилища прохода ``kind`` сейчас; смена состава — ``BARS_STREAM_INSTRUMENTS``."""
        prelim, final = stream_names(self._config, self._storages, self._now().date())
        composition = (tuple(prelim), tuple(final))
        if composition != self._composition:
            self._composition = composition
            storages = {i.storage_name for i in self._storages}
            replaced = {i.underlying for i in self._storages}
            logger.info(
                "BARS_STREAM_INSTRUMENTS: %d (хранилища контрактов %d, "
                "непрерывные вместо хранилищ — %d)",
                len(final),
                sum(1 for name in final if name in storages),
                sum(1 for i in self._config.instruments if i.is_continuous and i.id in replaced),
            )
        return [name for name in (prelim if kind == PRELIM else final) if name in self._repos]

    def _get_client(self) -> RedisLike:
        if self._client is None:
            self._client = self._factory()
        return self._client

    # ------------------------------------------------------------------ #
    # Цикл
    # ------------------------------------------------------------------ #
    async def run(self) -> None:
        """SPEC-0018 G-7: упавший цикл перезапускается, сбор не ждёт."""
        while True:
            try:
                await self._loop()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                logger.exception("BARS_STREAM_FAILED: цикл упал, перезапуск")
                await asyncio.sleep(RESTART_DELAY_SEC)

    async def _loop(self) -> None:
        while True:
            await self.run_once()
            await asyncio.sleep(PASS_INTERVAL_SEC)

    async def run_once(self, *, force_final: bool = False) -> None:
        now = self._now()
        await self.build_preliminary()
        if force_final or self._last_final is None or now - self._last_final >= FINAL_EVERY:
            await self.build_final()
            self._last_final = now
        if await self._outbox.publish_due():
            await self._outbox.trim_if_due()
        self._roll_stats(now)

    async def publish_due(self) -> bool:
        return await self._outbox.publish_due()

    async def trim_if_due(self) -> None:
        await self._outbox.trim_if_due()

    # ------------------------------------------------------------------ #
    # preliminary
    # ------------------------------------------------------------------ #
    async def build_preliminary(self) -> None:
        await self._pass(PRELIM, self._preliminary)

    async def _preliminary(self, name: str) -> Batch | None:
        mark = self._watermark(name)
        if mark is None:
            return None  # коллектор ещё не записал ни одного пакета
        now = self._now()
        # SPEC-0018 G-6: бар готов, когда записано всё, что пришло до закрытия + запас.
        ready = mark - timedelta(seconds=self._settings.settle_sec)
        floor_catch_up = now - timedelta(hours=self._settings.catch_up_hours)
        cursors, meta = self._cursors(PRELIM, name, ready)
        windows: dict[str, tuple[datetime, datetime]] = {}
        for tf in self._tfs:
            start = max(cursors[tf], floor_tf(floor_catch_up, tf))
            end = floor_tf(ready, tf)
            if end > start:
                windows[tf] = (start, end)
        if not windows:
            return [], meta
        repo = self._repos[name]
        rows: Rows = await asyncio.to_thread(
            reader.get_cluster_bars_multi,
            self._config,
            repo,
            name,
            windows,
            now,
            closed_by=ready,
        )
        events: list[ev.Event] = []
        late: list[tuple[str, datetime, float]] = []
        for tf, bars in rows.items():
            for row in bars:
                # Бар, уже final к первой сборке (догон), получит только final (G-3).
                if row["revision"] != cb.REVISION_PRELIMINARY:
                    continue
                event = self._event(name, row)
                if event is None:
                    continue
                events.append(event)
                close = self._close(row)
                latency = (now - close).total_seconds()
                self._count(row, latency)
                if latency > LATE_SEC:
                    late.append((tf, close, latency))
        meta.update(
            {self._key(PRELIM, name, tf): cb.iso(end) for tf, (_start, end) in windows.items()}
        )
        if late:
            worst = max(late, key=lambda item: item[2])
            logger.warning(
                "BARS_LATE %s: %d баров позже %.0f с, максимум %.1f с (%s, закрытие %s)",
                name,
                len(late),
                LATE_SEC,
                worst[2],
                worst[0],
                cb.iso(worst[1]),
            )
        return events, meta

    # ------------------------------------------------------------------ #
    # final
    # ------------------------------------------------------------------ #
    async def build_final(self) -> None:
        await self._pass(FINAL, self._final)

    async def _final(self, name: str) -> Batch | None:
        repo = self._repos[name]
        if not await asyncio.to_thread(repo.exists):
            return None
        now = self._now()
        verified, final_days = await asyncio.to_thread(self._verdicts, repo)
        cursors, meta = self._cursors(FINAL, name, now)
        # Курсор final ограничен только горизонтом (не окном догона): иначе бары
        # старше догона пропускались бы молча, без BARS_FINAL_EXPIRED.
        horizon = now - timedelta(days=self._settings.final_horizon_days)
        windows: dict[str, tuple[datetime, datetime]] = {}
        expired: dict[str, tuple[datetime, datetime]] = {}
        build: dict[str, tuple[datetime, datetime]] = {}
        for tf in self._tfs:
            first = cursors[tf]
            start = max(first, floor_tf(horizon, tf))
            if first < start:
                # SPEC-0018 G-3: дольше final_horizon_days бар final не ждёт.
                expired[tf] = (first, start)
            end = max(start, self._final_end(start, tf, verified, final_days))
            windows[tf] = (start, end)
            if end > first:  # истёкшие и готовые — одним чтением тиков
                build[tf] = (first, end)
        if not build:
            return [], meta
        rows: Rows = await asyncio.to_thread(
            reader.get_cluster_bars_multi, self._config, repo, name, build, now
        )
        events: list[ev.Event] = []
        for tf in build:
            start, end = windows[tf]
            gone = expired.get(tf)
            stop = end
            missing = 0
            for row in rows.get(tf, []):
                open_time = row["open_time"]
                assert isinstance(open_time, datetime)
                if row["revision"] == cb.REVISION_FINAL:
                    event = self._event(name, row)
                    if event is not None:
                        events.append(event)
                        self._count(row, None)
                    continue
                if gone is not None and open_time < gone[1]:
                    missing += 1  # истёк: курсор проходит его без final
                    continue
                # Бар окна не final (вердикт дня пересмотрен) — курсор ждёт его.
                stop = min(stop, open_time)
            meta[self._key(FINAL, name, tf)] = cb.iso(max(stop, start))
            if gone is not None and missing:
                logger.warning(
                    "BARS_FINAL_EXPIRED %s %s: %d баров без final за %.0f дн. (%s…%s)",
                    name,
                    tf,
                    missing,
                    self._settings.final_horizon_days,
                    cb.iso(gone[0]),
                    cb.iso(gone[1]),
                )
        return events, meta

    @staticmethod
    def _verdicts(repo: MarketDataRepository) -> tuple[datetime | None, set[str]]:
        verified = reader.get_verified_until(repo)
        days = repo.day_verdicts()
        final_days = (
            set(days.loc[days["status"] == "FINAL", "trade_date"]) if not days.empty else set()
        )
        if verified is not None:
            verified = reader.parse_utc(verified.isoformat())
        return verified, {str(d) for d in final_days}

    @staticmethod
    def _final_end(
        start: datetime, tf: str, verified: datetime | None, final_days: set[str]
    ) -> datetime:
        """Начало первого бара от ``start``, который ещё не final по SPEC-0017."""
        end = floor_tf(verified, tf) if verified is not None else start
        day = start.date()
        while day.isoformat() in final_days:  # день FINAL сверен целиком
            day += timedelta(days=1)
        by_days = datetime.combine(day, datetime.min.time(), tzinfo=UTC)
        return max(end, by_days if by_days > start else start)

    # ------------------------------------------------------------------ #
    # Общее
    # ------------------------------------------------------------------ #
    async def _pass(
        self, kind: str, job: Callable[[str], Coroutine[Any, Any, Batch | None]]
    ) -> None:
        """Проход по инструментам: курсоры — одним чтением, записи и курсоры всех
        инструментов — одной транзакцией outbox в конце (один fsync на проход).

        SPEC-0018 G-7: ошибка инструмента — ERROR, его записи и курсоры не пишутся,
        остальные идут дальше.
        """
        self._meta = await asyncio.to_thread(self._repo.meta_items)
        events: list[ev.Event] = []
        meta: dict[str, str] = {}
        for name in self.names(kind):
            try:
                result = await job(name)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                self._log_failure(name, kind, exc)
                continue
            if result is not None:
                events.extend(result[0])
                meta.update(result[1])
        if events or meta:
            await self._enqueue(events, meta)

    def _log_failure(self, name: str, kind: str, exc: Exception) -> None:
        now = self._now()
        key = f"{kind}:{name}"
        last = self._last_error_log.get(key)
        if last is None or now - last >= LOG_ERROR_EVERY:
            logger.error("BARS_BUILD_FAILED %s %s: %r", name, kind, exc, exc_info=exc)
            self._last_error_log[key] = now

    def _cursors(
        self, kind: str, name: str, moment: datetime
    ) -> tuple[dict[str, datetime], dict[str, str]]:
        """Курсоры таймфреймов и курсоры для первой записи: первый запуск ставит
        preliminary и final на текущий бар — история не переигрывается."""
        out: dict[str, datetime] = {}
        init: dict[str, str] = {}
        for tf in self._tfs:
            stored = self._meta.get(self._key(kind, name, tf))
            if stored is None:
                start = floor_tf(min(moment, self._now()), tf)
                for k in (PRELIM, FINAL):
                    key = self._key(k, name, tf)
                    if key not in self._meta:
                        init[key] = cb.iso(start)
                out[tf] = start
            else:
                out[tf] = ev.parse_iso(stored)
        return out, init

    @staticmethod
    def _key(kind: str, name: str, tf: str) -> str:
        return f"{kind}:{name}:{tf}"

    @staticmethod
    def _close(row: Mapping[str, object]) -> datetime:
        open_time = row["open_time"]
        assert isinstance(open_time, datetime)
        return open_time + timedelta(minutes=cb.TF_MINUTES[str(row["timeframe"])])

    def _event(self, name: str, row: dict[str, object]) -> ev.Event | None:
        if not row.get("secid"):
            # SPEC-0018 G-2: без тикера биржи робот бар не сопоставит (лог — раз в минуту).
            now, key = self._now(), f"nosecid:{name}"
            last = self._last_error_log.get(key)
            if last is None or now - last >= LOG_ERROR_EVERY:
                logger.warning(
                    "BARS_NO_SECID %s %s: нет решения ролла на день бара",
                    name,
                    cb.iso(self._close(row)),
                )
                self._last_error_log[key] = now
            return None
        return ev.bar_event(cb.bar_resource(row), self._close(row))

    async def _enqueue(self, events: list[ev.Event], meta: dict[str, str]) -> None:
        payload = [(str(e["event_id"]), ev.dumps(e)) for e in events]
        await asyncio.to_thread(self._repo.enqueue_events, payload, ev.iso(self._now()), meta)

    # ------------------------------------------------------------------ #
    # BARS_STATS
    # ------------------------------------------------------------------ #
    def _count(self, row: Mapping[str, object], latency: float | None) -> None:
        stats = self._day_stats(self._now().date())
        stats.counts[(str(row["timeframe"]), str(row["revision"]))] += 1
        if latency is not None:
            stats.latencies.append(latency)
            stats.none += row["label"] == cb.NONE
            stats.not_ok += row["quality"] != cb.QUALITY_OK

    def _day_stats(self, day: date) -> _DayStats:
        if self._stats is None or self._stats.day != day:
            self._stats = _DayStats(day)
        return self._stats

    def _roll_stats(self, now: datetime) -> None:
        stats = self._stats
        if stats is None or stats.day == now.date():
            return
        self._stats = _DayStats(now.date())
        logger.info("%s", stats_line(stats))


def stats_line(stats: _DayStats) -> str:
    """``BARS_STATS`` за день: записи по таймфреймам, задержка preliminary, доли."""
    by_tf: dict[str, dict[str, int]] = defaultdict(dict)
    for (tf, revision), n in sorted(stats.counts.items()):
        by_tf[tf][revision] = n
    parts = ", ".join(
        f"{tf} {v.get(cb.REVISION_PRELIMINARY, 0)}/{v.get(cb.REVISION_FINAL, 0)}"
        for tf, v in by_tf.items()
    )
    lat = sorted(stats.latencies)
    if lat:
        p95 = lat[min(len(lat) - 1, int(round(0.95 * (len(lat) - 1))))]
        latency = f"p50 {statistics.median(lat):.1f} с, p95 {p95:.1f} с, max {lat[-1]:.1f} с"
        shares = f"NONE {stats.none / len(lat):.1%}, не ok {stats.not_ok / len(lat):.1%}"
    else:
        latency, shares = "нет", "—"
    return (
        f"BARS_STATS {stats.day.isoformat()}: preliminary/final {parts or '—'}; "
        f"задержка preliminary {latency}; {shares}"
    )
