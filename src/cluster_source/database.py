"""Слой доступа к данным: гибридное хранилище SQLite (горячее) + Parquet (холодное).

Вся персистентность инкапсулирована в :class:`MarketDataRepository`. Бизнес-
логика никогда не выполняет сырые SQL-запросы напрямую.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TypeVar, cast

import pandas as pd
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from cluster_source.config import Instrument

logger = logging.getLogger(__name__)

HOT_RETENTION_DAYS = 7
#: Ключ курсора сверки с ISS в ``meta`` (SPEC-0005).
RECON_CURSOR_KEY = "recon_verified_until"

_Row = TypeVar("_Row")


def _opt_int(value: object) -> int | None:
    if value is None or (isinstance(value, float) and value != value):  # NaN из pandas
        return None
    return int(str(value)) if not isinstance(value, int | float) else int(value)


def _first_per_tradeno(rows: Iterable[_Row], key: Callable[[_Row], int]) -> list[_Row]:
    """Первая копия каждой сделки бумаги, порядок сохраняется.

    SPEC-0003 G-4: с новой датой ISS повторяет сделки открытия сессий выходного
    дня, и сделка оказывается в лентах нескольких дат.
    """
    seen: set[int] = set()
    out: list[_Row] = []
    for row in rows:
        k = key(row)
        if k not in seen:
            seen.add(k)
            out.append(row)
    return out


class DataCorruptionError(RuntimeError):
    """Возникает, когда шаг архивации создал некорректный или пустой Parquet-файл."""


class MarketDataRepository:
    """Владеет горячим SQLite-хранилищем и холодным Parquet-хранилищем.

    Предназначен для внедрения (Dependency Injection) в коллектор и архиватор,
    а не для глобального импорта.
    """

    def __init__(self, repo_path: Path, instrument: Instrument) -> None:
        self.instrument = instrument
        self._storage_dir = repo_path / instrument.storage_name
        self._memory_dir = repo_path / "_sqlite"
        self._memory_dir.mkdir(parents=True, exist_ok=True)
        self._db_path = self._memory_dir / f"{instrument.storage_name}.sqlite3"

    def exists(self) -> bool:
        """Есть ли база инструмента: API чтения (SPEC-0016 G-1) её не создаёт."""
        return self._db_path.exists()

    # ------------------------------------------------------------------ #
    # Управление подключениями
    # ------------------------------------------------------------------ #
    @contextmanager
    def session(self) -> Iterator[sqlite3.Connection]:
        """Контекстный менеджер, отдающий SQLite-подключение в режиме WAL.

        Режим WAL критичен: торговый робот читает тики из той же базы, пока
        коллектор непрерывно пишет в неё.
        """
        conn = sqlite3.connect(self._db_path, timeout=30)
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=15000;")
            self._ensure_schema(conn)
            yield conn
        finally:
            conn.close()

    @staticmethod
    def _ensure_schema(conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ticks_hot_store (
                ticker     TEXT NOT NULL,
                timestamp  DATETIME NOT NULL,
                price      REAL NOT NULL,
                volume     INTEGER NOT NULL,
                direction  TEXT NOT NULL,
                trade_id   TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ticks_ticker_ts ON ticks_hot_store (ticker, timestamp)"
        )
        # SPEC-0005: источник строки и биржевой номер сделки (миграция старых баз).
        columns = {row[1] for row in conn.execute("PRAGMA table_info(ticks_hot_store)")}
        if "origin" not in columns:
            conn.execute(
                "ALTER TABLE ticks_hot_store ADD COLUMN origin TEXT NOT NULL DEFAULT 'stream'"
            )
        if "exchange_trade_no" not in columns:
            conn.execute("ALTER TABLE ticks_hot_store ADD COLUMN exchange_trade_no INTEGER")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS open_interest (ts TEXT NOT NULL, value INTEGER NOT NULL)"
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_open_interest_ts ON open_interest (ts)")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS day_verdicts (
                trade_date   TEXT PRIMARY KEY,
                status       TEXT NOT NULL,
                ours_n       INTEGER NOT NULL,
                ref_n        INTEGER NOT NULL,
                ours_volume  REAL NOT NULL,
                ref_volume   REAL NOT NULL,
                reference    TEXT NOT NULL,
                detail       TEXT NOT NULL,
                checked_at   TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS minute_verdicts (
                minute    TEXT PRIMARY KEY,
                status    TEXT NOT NULL,
                stream_n  INTEGER NOT NULL,
                iss_n     INTEGER NOT NULL,
                repaired  INTEGER NOT NULL,
                detail    TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS days_to_refresh (
                day        TEXT PRIMARY KEY,
                reason     TEXT NOT NULL,
                marked_at  TEXT NOT NULL
            )
            """
        )
        # SPEC-0014 G-1: активный контракт непрерывного фьючерса на день — один раз.
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS active_contract (
                day         TEXT PRIMARY KEY,
                ticker      TEXT NOT NULL,
                reason      TEXT NOT NULL,
                basis       TEXT,
                decided_at  TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key    TEXT PRIMARY KEY,
                value  TEXT NOT NULL
            )
            """
        )
        # SPEC-0018 G-8: secid → T-Invest instrument_uid (контракты непрерывного — свои строки).
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS instrument_uids (
                secid       TEXT PRIMARY KEY,
                uid         TEXT NOT NULL,
                figi        TEXT,
                updated_at  TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS degraded_minutes (
                minute  TEXT NOT NULL,
                reason  TEXT NOT NULL,
                PRIMARY KEY (minute, reason)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS quality_events (
                ts       TEXT NOT NULL,
                state    TEXT NOT NULL,
                reasons  TEXT NOT NULL
            )
            """
        )

    # ------------------------------------------------------------------ #
    # Запись в горячее хранилище (SQLite) — батчами
    # ------------------------------------------------------------------ #
    def insert_ticks(self, rows: Sequence[dict[str, object]]) -> None:
        """Массовая вставка строк в рамках одной явной транзакции.

        ``rows`` — словари с ключами: ticker, timestamp, price, volume,
        direction, trade_id.
        """
        if not rows:
            return
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                self._insert_rows(conn, rows)
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def replace_hot_day(self, day: str, rows: Sequence[dict[str, object]]) -> None:
        """Атомарно заменяет все строки дня ``day`` (UTC) этого инструмента на ``rows``.

        Удаление и вставка выполняются в одной транзакции, поэтому читатель
        никогда не видит день пустым или задвоенным.
        """
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                conn.execute(
                    "DELETE FROM ticks_hot_store WHERE ticker = ? AND substr(timestamp, 1, 10) = ?",
                    (self.instrument.storage_name, day),
                )
                self._insert_rows(conn, rows)
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def _insert_rows(self, conn: sqlite3.Connection, rows: Sequence[dict[str, object]]) -> None:
        conn.executemany(
            """
            INSERT INTO ticks_hot_store
                (ticker, timestamp, price, volume, direction, trade_id, origin, exchange_trade_no)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    r["ticker"],
                    self._iso(r["timestamp"]),
                    self._as_float(r["price"]),
                    self._as_int(r["volume"]),
                    r["direction"],
                    str(r["trade_id"]),
                    str(r.get("origin") or "stream"),
                    _opt_int(r.get("exchange_trade_no")),
                )
                for r in rows
            ],
        )

    @staticmethod
    def _iso(value: object) -> str:
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=UTC)
            # Всегда с микросекундами: единый формат строк в SQLite.
            return value.astimezone(UTC).isoformat(timespec="microseconds")
        return str(value)

    @staticmethod
    def _as_float(value: object) -> float:
        return float(cast(Any, value))

    @staticmethod
    def _as_int(value: object) -> int:
        return int(cast(Any, value))

    # ------------------------------------------------------------------ #
    # Чтение горячего хранилища (SQLite)
    # ------------------------------------------------------------------ #
    def read_ticks(self, start: datetime, end: datetime, ticker: str | None = None) -> pd.DataFrame:
        """Читает тики из горячего хранилища за [start, end).

        Временные метки нормализуются в UTC.
        """
        ticker = ticker or self.instrument.storage_name
        with self.session() as conn:
            df = pd.read_sql_query(
                """
                SELECT ticker, timestamp, price, volume, direction, trade_id,
                       origin, exchange_trade_no
                FROM ticks_hot_store
                WHERE ticker = ?
                  AND timestamp >= ? AND timestamp < ?
                """,
                conn,
                params=(ticker, self._iso(start), self._iso(end)),
            )
        if not df.empty:
            # Строки, записанные до унификации формата, бывают без дробной части.
            df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
        return df

    def hot_rows_for_day(self, day: datetime) -> pd.DataFrame:
        """Возвращает все строки горячего хранилища за указанный календарный день (UTC)."""
        day = self._utc_midnight(day)
        return self.read_ticks(day, day + pd.Timedelta(days=1))

    def purge_hot_before(self, cutoff: datetime) -> int:
        """Удаляет строки горячего хранилища строго старше ``cutoff`` (UTC)."""
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                cur = conn.execute(
                    "DELETE FROM ticks_hot_store WHERE timestamp < ?",
                    (self._iso(cutoff),),
                )
                rowcount = cur.rowcount
                # SPEC-0007: ряд ОИ из стрима хранится столько же, сколько горячие тики.
                conn.execute("DELETE FROM open_interest WHERE ts < ?", (self._iso(cutoff),))
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        logger.info("Из горячего хранилища удалено %d устаревших строк", rowcount)
        return rowcount

    def count_hot(self) -> int:
        with self.session() as conn:
            cur = conn.execute("SELECT COUNT(*) FROM ticks_hot_store")
            row = cur.fetchone()
            return 0 if row is None else int(row[0])

    def hot_days_available(self, ticker: str | None = None) -> set[str]:
        """Возвращает набор строк дат (UTC), присутствующих в горячем хранилище."""
        ticker = ticker or self.instrument.storage_name
        with self.session() as conn:
            cur = conn.execute(
                "SELECT DISTINCT substr(timestamp, 1, 10) FROM ticks_hot_store WHERE ticker = ?",
                (ticker,),
            )
            return {row[0] for row in cur.fetchall()}

    # ------------------------------------------------------------------ #
    # Отметки «день требует перекачки из официального архива»
    # ------------------------------------------------------------------ #
    def mark_days_for_refresh(
        self, days: Iterable[str], reason: str, *, override: bool = False
    ) -> None:
        """Отмечает дни (``YYYY-MM-DD``, UTC) как неполные.

        Повторная отметка не меняет причину, если не задан ``override``.
        """
        marked_at = datetime.now(UTC).isoformat()
        params = [(day, reason, marked_at) for day in days]
        if not params:
            return
        verb = "INSERT OR REPLACE" if override else "INSERT OR IGNORE"
        with self.session() as conn:
            conn.executemany(
                f"{verb} INTO days_to_refresh (day, reason, marked_at) VALUES (?, ?, ?)",
                params,
            )
            conn.commit()

    def days_to_refresh(self) -> dict[str, str]:
        """Возвращает отмеченные дни: ``{YYYY-MM-DD: причина}``."""
        with self.session() as conn:
            cur = conn.execute("SELECT day, reason FROM days_to_refresh")
            return {str(day): str(reason) for day, reason in cur.fetchall()}

    def clear_refresh_mark(self, day: str) -> None:
        with self.session() as conn:
            conn.execute("DELETE FROM days_to_refresh WHERE day = ?", (day,))
            conn.commit()

    # ------------------------------------------------------------------ #
    # Сверка с лентой ISS (SPEC-0005)
    # ------------------------------------------------------------------ #
    def read_ticks_for_reconcile(
        self, start: datetime, end: datetime
    ) -> list[tuple[int, str, float, int, str]]:
        """Строки горячего хранилища за [start, end): ``(rowid, время, цена, объём, сторона)``."""
        with self.session() as conn:
            return [
                (int(r[0]), str(r[1]), float(r[2]), int(r[3]), str(r[4]))
                for r in conn.execute(
                    "SELECT rowid, timestamp, price, volume, direction FROM ticks_hot_store"
                    " WHERE ticker = ? AND timestamp >= ? AND timestamp < ? ORDER BY timestamp",
                    (self.instrument.storage_name, self._iso(start), self._iso(end)),
                ).fetchall()
            ]

    def apply_minute_verdict(
        self,
        minute: str,
        verdict: tuple[str, int, int, int, str],
        assignments: Sequence[tuple[int, int]],
        delete_rowids: Sequence[int],
        new_rows: Sequence[dict[str, object]],
        cursor: str,
    ) -> None:
        """Применяет вердикт минуты одной транзакцией (SPEC-0005 G-5).

        ``verdict`` — ``(status, stream_n, iss_n, repaired, detail)``;
        ``assignments`` — ``(rowid, TRADENO)`` для сделок стрима;
        ``delete_rowids`` / ``new_rows`` — замена несовпавших секунд;
        ``cursor`` — новый курсор сверки (конец минуты).
        """
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                conn.executemany(
                    "UPDATE ticks_hot_store SET exchange_trade_no = ? WHERE rowid = ?",
                    [(tradeno, rowid) for rowid, tradeno in assignments],
                )
                conn.executemany(
                    "DELETE FROM ticks_hot_store WHERE rowid = ?", [(r,) for r in delete_rowids]
                )
                self._insert_rows(conn, new_rows)
                if verdict[0]:
                    conn.execute(
                        "INSERT OR REPLACE INTO minute_verdicts"
                        " (minute, status, stream_n, iss_n, repaired, detail)"
                        " VALUES (?, ?, ?, ?, ?, ?)",
                        (minute, *verdict),
                    )
                conn.execute(
                    "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
                    (RECON_CURSOR_KEY, cursor),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def save_minute_verdicts(self, rows: Sequence[tuple[str, str, int, int, int, str]]) -> None:
        """Записывает вердикты минут без сдвига курсора сверки (хвост сессии, SPEC-0011).

        ``rows`` — ``(minute, status, stream_n, iss_n, repaired, detail)``.
        """
        if not rows:
            return
        with self.session() as conn:
            conn.executemany(
                "INSERT OR REPLACE INTO minute_verdicts"
                " (minute, status, stream_n, iss_n, repaired, detail) VALUES (?, ?, ?, ?, ?, ?)",
                rows,
            )
            conn.commit()

    def verified_until(self) -> str | None:
        """Курсор сверки: всё раньше этого момента сверено с ISS (SPEC-0005)."""
        return self.get_meta(RECON_CURSOR_KEY)

    def read_minute_verdicts(self, start: datetime, end: datetime) -> pd.DataFrame:
        """Вердикты сверки минут в ``[start, end)``."""
        start, end = self._as_utc(start), self._as_utc(end)
        with self.session() as conn:
            rows = conn.execute(
                "SELECT minute, status, stream_n, iss_n, repaired, detail FROM minute_verdicts"
                " WHERE minute >= ? AND minute < ? ORDER BY minute",
                (start.replace(second=0, microsecond=0).isoformat(), end.isoformat()),
            ).fetchall()
        df = pd.DataFrame(
            rows, columns=["minute", "status", "stream_n", "iss_n", "repaired", "detail"]
        )
        df["minute"] = pd.to_datetime(df["minute"], utc=True, format="ISO8601")
        return df

    # ------------------------------------------------------------------ #
    # Открытый интерес из стрима (SPEC-0007)
    # ------------------------------------------------------------------ #
    def insert_open_interest(self, rows: Sequence[tuple[datetime, int]]) -> None:
        if not rows:
            return
        with self.session() as conn:
            conn.executemany(
                "INSERT INTO open_interest (ts, value) VALUES (?, ?)",
                [(self._iso(ts), int(value)) for ts, value in rows],
            )
            conn.commit()

    def read_open_interest(self, start: datetime, end: datetime) -> pd.DataFrame:
        """Ряд ОИ из стрима за [start, end): колонки ``ts`` (UTC), ``value``."""
        with self.session() as conn:
            rows = conn.execute(
                "SELECT ts, value FROM open_interest WHERE ts >= ? AND ts < ? ORDER BY ts",
                (self._iso(start), self._iso(end)),
            ).fetchall()
        df = pd.DataFrame(rows, columns=["ts", "value"])
        df["ts"] = pd.to_datetime(df["ts"], utc=True, format="ISO8601")
        return df

    # ------------------------------------------------------------------ #
    # Окончательный статус дня (SPEC-0006)
    # ------------------------------------------------------------------ #
    def day_totals(self, day: str) -> tuple[int, float]:
        """Число сделок и сумма объёма за календарный день UTC — из того же
        источника, что читает ридер: Parquet дня, иначе SQLite."""
        path = self.parquet_day_path(day)
        if path is not None:
            column = pq.read_table(path, columns=["volume"]).column("volume")
            return len(column), float(sum(v or 0 for v in column.to_pylist()))
        with self.session() as conn:
            row = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(volume), 0) FROM ticks_hot_store"
                " WHERE ticker = ? AND substr(timestamp, 1, 10) = ?",
                (self.instrument.storage_name, day),
            ).fetchone()
        return int(row[0]), float(row[1])

    def read_day(self, day: str) -> pd.DataFrame:
        """Сделки календарного дня UTC (``timestamp``, ``price``, ``volume``,
        ``direction``) — из того же источника, что читает ридер: Parquet дня,
        иначе SQLite."""
        columns = ["timestamp", "price", "volume", "direction"]
        path = self.parquet_day_path(day)
        if path is not None:
            df = pd.read_parquet(path, columns=columns)
            df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
            return df
        start = datetime.fromisoformat(day).replace(tzinfo=UTC)
        df = self.read_ticks(start, start + pd.Timedelta(days=1))
        if df.empty:
            return pd.DataFrame(
                {
                    "timestamp": pd.Series(dtype="datetime64[ns, UTC]"),
                    "price": pd.Series(dtype=float),
                    "volume": pd.Series(dtype=float),
                    "direction": pd.Series(dtype=str),
                }
            )
        return df[columns]

    def set_day_verdict(
        self,
        trade_date: str,
        status: str,
        ours: tuple[int, float],
        ref: tuple[int, float],
        reference: str,
        detail: str,
    ) -> None:
        with self.session() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO day_verdicts (trade_date, status, ours_n, ref_n,"
                " ours_volume, ref_volume, reference, detail, checked_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    trade_date,
                    status,
                    ours[0],
                    ref[0],
                    ours[1],
                    ref[1],
                    reference,
                    detail,
                    datetime.now(UTC).isoformat(),
                ),
            )
            conn.commit()

    def day_verdicts(self) -> pd.DataFrame:
        """Все вердикты дней (SPEC-0006), по возрастанию торгового дня."""
        with self.session() as conn:
            rows = conn.execute(
                "SELECT trade_date, status, ours_n, ref_n, ours_volume, ref_volume, reference,"
                " detail, checked_at FROM day_verdicts ORDER BY trade_date"
            ).fetchall()
        return pd.DataFrame(
            rows,
            columns=[
                "trade_date",
                "status",
                "ours_n",
                "ref_n",
                "ours_volume",
                "ref_volume",
                "reference",
                "detail",
                "checked_at",
            ],
        )

    # ------------------------------------------------------------------ #
    # Качество данных (SPEC-0004)
    # ------------------------------------------------------------------ #
    def save_quality(
        self, minutes: Sequence[tuple[str, str]], events: Sequence[tuple[str, str, str]]
    ) -> None:
        """Сохраняет отметки минут ``(минута, причина)`` и переходы состояния одной транзакцией."""
        if not minutes and not events:
            return
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                conn.executemany(
                    "INSERT OR IGNORE INTO degraded_minutes (minute, reason) VALUES (?, ?)",
                    list(minutes),
                )
                conn.executemany(
                    "INSERT INTO quality_events (ts, state, reasons) VALUES (?, ?, ?)",
                    list(events),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def read_degraded_minutes(self, start: datetime, end: datetime) -> pd.DataFrame:
        """Минуты ``DEGRADED`` в ``[start, end)``: колонки ``minute`` (UTC), ``reasons``."""
        start, end = self._as_utc(start), self._as_utc(end)
        with self.session() as conn:
            rows = conn.execute(
                "SELECT minute, group_concat(reason, ',') FROM degraded_minutes"
                " WHERE minute >= ? AND minute < ? GROUP BY minute ORDER BY minute",
                (start.replace(second=0, microsecond=0).isoformat(), end.isoformat()),
            ).fetchall()
        df = pd.DataFrame(rows, columns=["minute", "reasons"])
        df["minute"] = pd.to_datetime(df["minute"], utc=True, format="ISO8601")
        return df

    def read_quality_events(self, after_rowid: int) -> list[tuple[int, str, str, str]]:
        """Переходы состояния после ``after_rowid``: ``(rowid, момент, состояние, причины)``.

        Таблица ``quality_events`` — outbox событий качества (SPEC-0008).
        """
        with self.session() as conn:
            return [
                (int(r[0]), str(r[1]), str(r[2]), str(r[3]))
                for r in conn.execute(
                    "SELECT rowid, ts, state, reasons FROM quality_events WHERE rowid > ?"
                    " ORDER BY rowid",
                    (after_rowid,),
                ).fetchall()
            ]

    def max_quality_event_rowid(self) -> int:
        with self.session() as conn:
            row = conn.execute("SELECT COALESCE(MAX(rowid), 0) FROM quality_events").fetchone()
        return int(row[0])

    def quality_state(self) -> dict[str, object] | None:
        """Текущее состояние инструмента — последняя строка журнала ``quality_events``."""
        with self.session() as conn:
            row = conn.execute(
                "SELECT ts, state, reasons FROM quality_events ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
        if row is None:
            return None
        return {"since": row[0], "state": row[1], "reasons": [r for r in row[2].split(",") if r]}

    def quality_events_between(self, start: datetime, end: datetime) -> list[tuple[str, str, str]]:
        """Переходы ``(момент, состояние, причины)`` с моментом в ``[start, end)`` по порядку
        записи, плюс последний переход до ``start`` и первый с ``end`` (SPEC-0016):
        по ним видно состояние на начало окна и конец интервала, открытого в окне."""
        start, end = self._as_utc(start), self._as_utc(end)
        lo, hi = start.isoformat(), end.isoformat()
        with self.session() as conn:
            before = conn.execute(
                "SELECT rowid, ts, state, reasons FROM quality_events WHERE ts < ?"
                " ORDER BY rowid DESC LIMIT 1",
                (lo,),
            ).fetchall()
            inside = conn.execute(
                "SELECT rowid, ts, state, reasons FROM quality_events WHERE ts >= ? AND ts < ?"
                " ORDER BY rowid",
                (lo, hi),
            ).fetchall()
            after = conn.execute(
                "SELECT rowid, ts, state, reasons FROM quality_events WHERE ts >= ?"
                " ORDER BY rowid LIMIT 1",
                (hi,),
            ).fetchall()
        return [(str(r[1]), str(r[2]), str(r[3])) for r in [*before, *inside, *after]]

    def last_tick_time(self) -> datetime | None:
        """Время последней сделки в горячем хранилище (UTC) или ``None``."""
        with self.session() as conn:
            row = conn.execute(
                "SELECT MAX(timestamp) FROM ticks_hot_store WHERE ticker = ?",
                (self.instrument.storage_name,),
            ).fetchone()
        if row is None or row[0] is None:
            return None
        moment: datetime = pd.to_datetime(row[0], utc=True, format="ISO8601").to_pydatetime()
        return moment

    # ------------------------------------------------------------------ #
    # Служебные флаги (однократные операции обслуживания)
    # ------------------------------------------------------------------ #
    def get_meta(self, key: str) -> str | None:
        with self.session() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
            return None if row is None else str(row[0])

    def set_meta(self, key: str, value: str) -> None:
        with self.session() as conn:
            conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)", (key, value))
            conn.commit()

    # ------------------------------------------------------------------ #
    # Активный контракт непрерывного фьючерса (SPEC-0014)
    # ------------------------------------------------------------------ #
    def active_contract(self, day: str) -> dict[str, object] | None:
        """Решение на день: ``{ticker, reason, basis, decided_at}`` или ``None``."""
        with self.session() as conn:
            row = conn.execute(
                "SELECT ticker, reason, basis, decided_at FROM active_contract WHERE day = ?",
                (day,),
            ).fetchone()
        if row is None:
            return None
        return {"ticker": row[0], "reason": row[1], "basis": row[2], "decided_at": row[3]}

    def active_contracts(self) -> dict[str, str]:
        """Все решения ``{день: тикер}``."""
        with self.session() as conn:
            rows = conn.execute("SELECT day, ticker FROM active_contract").fetchall()
        return {str(r[0]): str(r[1]) for r in rows}

    def save_active_contract(
        self, day: str, ticker: str, reason: str, basis: str | None, decided_at: str
    ) -> bool:
        """Пишет решение, только если на день его ещё нет (SPEC-0014 G-1); True — записано."""
        with self.session() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO active_contract (day, ticker, reason, basis, decided_at)"
                " VALUES (?, ?, ?, ?, ?)",
                (day, ticker, reason, basis, decided_at),
            )
            conn.commit()
            return cur.rowcount == 1

    # ------------------------------------------------------------------ #
    # instrument_uid по тикеру биржи (SPEC-0018 G-8)
    # ------------------------------------------------------------------ #
    def save_uid(self, secid: str, uid: str, figi: str | None, now: str) -> str | None:
        """Запоминает ``uid`` тикера биржи; возвращает прежний ``uid``, если он был другим."""
        with self.session() as conn:
            row = conn.execute(
                "SELECT uid FROM instrument_uids WHERE secid = ?", (secid,)
            ).fetchone()
            conn.execute(
                "INSERT OR REPLACE INTO instrument_uids (secid, uid, figi, updated_at)"
                " VALUES (?, ?, ?, ?)",
                (secid, uid, figi or None, now),
            )
            conn.commit()
        return None if row is None or str(row[0]) == uid else str(row[0])

    def uids(self) -> dict[str, str]:
        """Все сохранённые соответствия ``{secid: uid}``."""
        with self.session() as conn:
            rows = conn.execute("SELECT secid, uid FROM instrument_uids").fetchall()
        return {str(r[0]): str(r[1]) for r in rows}

    # ------------------------------------------------------------------ #
    # Запись в холодное хранилище (Parquet)
    # ------------------------------------------------------------------ #
    def write_parquet(self, day: str, df: pd.DataFrame) -> Path:
        """Сохраняет полный день тиков в ``{storage}/{{YYYY-MM-DD}}.parquet``.

        Возвращает путь к файлу. Выбрасывает :class:`DataCorruptionError`,
        если файл не создан или пуст, чтобы вызывающий код мог проверять
        результат до очистки горячего хранилища.
        """
        if df.empty:
            raise DataCorruptionError(
                f"Нет строк для архивации: {self.instrument.storage_name} {day}"
            )

        df = df.copy()
        if not df.empty and "timestamp" in df.columns:
            df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)

        self._storage_dir.mkdir(parents=True, exist_ok=True)
        day_str = pd.Timestamp(day).strftime("%Y-%m-%d")
        path = self._storage_dir / f"{day_str}.parquet"
        df.to_parquet(path, compression="snappy", index=False)

        if not path.exists() or path.stat().st_size == 0:
            raise DataCorruptionError(
                f"Некорректный файл архива для {self.instrument.storage_name} {day}: {path}"
            )
        logger.info("Записан Parquet %s (%d строк)", path, len(df))
        return path

    # ------------------------------------------------------------------ #
    # Чтение холодного хранилища (Parquet)
    # ------------------------------------------------------------------ #
    def parquet_days_available(self) -> set[str]:
        if not self._storage_dir.exists():
            return set()
        return {p.stem for p in self._storage_dir.glob("*.parquet")}

    def read_parquet(self, start: datetime, end: datetime) -> pd.DataFrame:
        """Читает тики холодного хранилища с ``timestamp`` в [start, end) (UTC).

        Открываются только файлы дней, пересекающих интервал; строки
        фильтруются по точному времени.
        """
        start, end = self._as_utc(start), self._as_utc(end)
        first_day = self._utc_midnight(start)
        frames: list[pd.DataFrame] = []
        for path in sorted(self._storage_dir.glob("*.parquet")):
            file_day = self._parse_date(path.stem)
            if file_day is None:
                continue
            if first_day <= file_day < end:
                try:
                    frames.append(pd.read_parquet(path))
                except Exception as exc:  # pragma: no cover - defensive
                    logger.warning("Ошибка чтения %s: %s", path, exc)
        frames = [f for f in frames if not f.empty]
        if not frames:
            return pd.DataFrame()
        df = pd.concat(frames, ignore_index=True)
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
        mask = (df["timestamp"] >= pd.Timestamp(start)) & (df["timestamp"] < pd.Timestamp(end))
        return df.loc[mask].reset_index(drop=True)

    def parquet_day_path(self, day: str) -> Path | None:
        day_str = pd.Timestamp(day).strftime("%Y-%m-%d")
        path = self._storage_dir / f"{day_str}.parquet"
        return path if path.exists() else None

    def delete_day(self, day: str) -> None:
        """Удаляет день целиком из обоих хранилищ (строки SQLite и Parquet-файл).

        Нужен, когда официальный архив подтвердил, что биржевых сделок за день
        не было, а в хранилище лежат только отброшенные (дилерские) сделки.
        """
        self.replace_hot_day(day, [])
        path = self.parquet_day_path(day)
        if path is not None:
            path.unlink()
            logger.info("Удалён Parquet %s", path)

    # ------------------------------------------------------------------ #
    # Обнаружение / состояние
    # ------------------------------------------------------------------ #
    def first_day(self) -> str | None:
        """Первый UTC-день со сделками (Parquet или SQLite), ``None`` — данных нет.

        SPEC-0019 G-7: минимум имён Parquet и ``MIN(timestamp)`` горячего
        хранилища по индексу — без перебора всех сделок.
        """
        days = self.parquet_days_available()
        with self.session() as conn:
            row = conn.execute(
                "SELECT MIN(timestamp) FROM ticks_hot_store WHERE ticker = ?",
                (self.instrument.storage_name,),
            ).fetchone()
        if row is not None and row[0] is not None:
            days.add(str(row[0])[:10])
        return min(days) if days else None

    def available_days(self) -> set[str]:
        """Объединение горячих и холодных дней для этого инструмента."""
        return self.hot_days_available() | self.parquet_days_available()

    @staticmethod
    def _as_utc(value: datetime) -> datetime:
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @classmethod
    def _utc_midnight(cls, value: datetime) -> datetime:
        return cls._as_utc(value).replace(hour=0, minute=0, second=0, microsecond=0)

    @staticmethod
    def _parse_date(value: str) -> datetime | None:
        try:
            return datetime.fromisoformat(value).replace(tzinfo=UTC)
        except ValueError:
            return None


#: Колонки ленты ISS в SQLite и Parquet (SPEC-0003).
ISS_COLUMNS = (
    "market",
    "feed_date",
    "secid",
    "board",
    "tradeno",
    "timestamp",
    "trade_date",
    "price",
    "quantity",
    "direction",
    "period",
    "session",
    "open_position",
    "off_market",
    "recno",
)
_ISS_EXPORT_CHUNK = 200_000


class IssTapeRepository:
    """Лента Мосбиржи из ISS (SPEC-0003): весь рынок, по одной ленте на рынок.

    Сделки текущей ленты копятся в SQLite ``_sqlite/_iss.sqlite3`` (таблица
    ``iss_trades``). Ключ уникальности (``market``, ``secid``, ``tradeno``)
    исключает дубли при повторной загрузке (SPEC-0003 G-4). После смены дня
    в ISS лента выгружается в ``_iss/{market}/{feed_date}.parquet``.
    ``feed_date`` — календарная дата (МСК) первой сделки ленты; торговый день
    биржи (``TRADE_SESSION_DATE``) хранится отдельно в ``trade_date``: сделки
    сессии выходного дня относятся к следующему торговому дню.
    """

    def __init__(self, repo_path: Path) -> None:
        sqlite_dir = repo_path / "_sqlite"
        sqlite_dir.mkdir(parents=True, exist_ok=True)
        self._db_path = sqlite_dir / "_iss.sqlite3"
        self._parquet_dir = repo_path / "_iss"

    @contextmanager
    def session(self) -> Iterator[sqlite3.Connection]:
        """SQLite-подключение в режиме WAL: сверка читает, пока сборщик пишет."""
        conn = sqlite3.connect(self._db_path, timeout=30)
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=15000;")
            self._ensure_schema(conn)
            yield conn
        finally:
            conn.close()

    @staticmethod
    def _ensure_schema(conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS iss_trades (
                market        TEXT NOT NULL,
                feed_date     TEXT NOT NULL,
                secid         TEXT NOT NULL,
                board         TEXT NOT NULL,
                tradeno       INTEGER NOT NULL,
                timestamp     TEXT NOT NULL,
                trade_date    TEXT NOT NULL,
                price         REAL NOT NULL,
                quantity      INTEGER NOT NULL,
                direction     TEXT NOT NULL,
                period        TEXT,
                session       TEXT,
                open_position INTEGER,
                off_market    INTEGER,
                recno         INTEGER,
                UNIQUE (market, secid, tradeno)
            )
            """
        )
        # SPEC-0007: RECNO — порядок заключения сделок FORTS (миграция старых баз).
        if "recno" not in {row[1] for row in conn.execute("PRAGMA table_info(iss_trades)")}:
            conn.execute("ALTER TABLE iss_trades ADD COLUMN recno INTEGER")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_iss_feed ON iss_trades (market, feed_date)")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_iss_secid_ts ON iss_trades (market, secid, timestamp)"
        )
        # SPEC-0005: границы текущей ленты — точечно по индексу, а не перебором миллионов строк.
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_iss_feed_ts"
            " ON iss_trades (market, feed_date, timestamp)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS iss_feed_state (
                market     TEXT PRIMARY KEY,
                head       TEXT NOT NULL,
                feed_date  TEXT NOT NULL,
                offset     INTEGER NOT NULL,  -- сохранено строк ленты
                last       TEXT,              -- курсор: TRADENO (акции) / RECNO (FORTS)
                caught_up  INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS iss_day_status (
                market      TEXT NOT NULL,
                day         TEXT NOT NULL,
                kind        TEXT NOT NULL,
                status      TEXT NOT NULL,
                detail      TEXT NOT NULL,
                checked_at  TEXT NOT NULL,
                PRIMARY KEY (market, day, kind)
            )
            """
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS iss_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS iss_day_totals (
                market      TEXT NOT NULL,
                trade_date  TEXT NOT NULL,
                secid       TEXT NOT NULL,
                numtrades   INTEGER NOT NULL,
                volume      REAL NOT NULL,
                PRIMARY KEY (market, trade_date, secid)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS iss_trading_dates (
                market      TEXT NOT NULL,
                trade_date  TEXT NOT NULL,
                trading     INTEGER NOT NULL,
                PRIMARY KEY (market, trade_date)
            )
            """
        )
        # SPEC-0012: календарь торговых дней ISS (исключения по датам и недельный шаблон).
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS iss_calendar (
                market      TEXT NOT NULL,
                day         TEXT NOT NULL,
                is_work_day INTEGER NOT NULL,
                start_time  TEXT,
                stop_time   TEXT,
                loaded_at   TEXT NOT NULL,
                PRIMARY KEY (market, day)
            )
            """
        )
        # SPEC-0012 этап 2: интервалы сессий по дням (T-Invest и ISS).
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trading_sessions (
                market      TEXT NOT NULL,
                day         TEXT NOT NULL,
                kind        TEXT NOT NULL,
                regime      TEXT,
                start_utc   TEXT NOT NULL,
                end_utc     TEXT NOT NULL,
                source      TEXT NOT NULL,
                exchange    TEXT NOT NULL,
                loaded_at   TEXT NOT NULL,
                PRIMARY KEY (market, day, source, kind, start_utc)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS iss_week_timetable (
                market      TEXT NOT NULL,
                week_day    INTEGER NOT NULL,
                is_work_day INTEGER NOT NULL,
                start_time  TEXT,
                stop_time   TEXT,
                PRIMARY KEY (market, week_day)
            )
            """
        )

    # ------------------------------------------------------------------ #
    # Состояние ленты
    # ------------------------------------------------------------------ #
    def feed_state(self, market: str) -> dict[str, object] | None:
        with self.session() as conn:
            row = conn.execute(
                "SELECT head, feed_date, offset, last, caught_up FROM iss_feed_state"
                " WHERE market = ?",
                (market,),
            ).fetchone()
        if row is None:
            return None
        return {
            "head": row[0],
            "feed_date": row[1],
            "offset": int(row[2]),
            "last": row[3],
            "caught_up": bool(row[4]),
        }

    def start_feed(self, market: str, head: str, feed_date: str) -> None:
        """Начинает новую ленту рынка с нулевого курсора."""
        with self.session() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO iss_feed_state"
                " (market, head, feed_date, offset, last, caught_up) VALUES (?, ?, ?, 0, NULL, 0)",
                (market, head, feed_date),
            )
            conn.commit()

    def set_feed_head(self, market: str, head: str) -> None:
        """Меняет первую сделку ленты, не трогая курсор (SPEC-0003 G-7)."""
        with self.session() as conn:
            conn.execute("UPDATE iss_feed_state SET head = ? WHERE market = ?", (head, market))
            conn.commit()

    def set_caught_up(self, market: str, caught_up: bool) -> None:
        with self.session() as conn:
            conn.execute(
                "UPDATE iss_feed_state SET caught_up = ? WHERE market = ?",
                (int(caught_up), market),
            )
            conn.commit()

    def append_page(
        self, market: str, rows: Sequence[dict[str, object]], offset: int, last: str
    ) -> int:
        """Сохраняет страницу ленты и курсор в одной транзакции; возвращает число новых строк."""
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                inserted = self._insert_iss_rows(conn, rows)
                conn.execute(
                    "UPDATE iss_feed_state SET offset = ?, last = ?, caught_up = 0"
                    " WHERE market = ?",
                    (offset, last, market),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        return inserted

    def stage_rows(self, rows: Sequence[dict[str, object]]) -> int:
        """Добавляет строки ленты без дублей; возвращает число новых строк."""
        if not rows:
            return 0
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                inserted = self._insert_iss_rows(conn, rows)
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        return inserted

    @staticmethod
    def _insert_iss_rows(conn: sqlite3.Connection, rows: Sequence[dict[str, object]]) -> int:
        if not rows:
            return 0
        placeholders = ", ".join("?" for _ in ISS_COLUMNS)
        before = conn.total_changes
        conn.executemany(
            f"INSERT OR IGNORE INTO iss_trades ({', '.join(ISS_COLUMNS)}) VALUES ({placeholders})",
            [tuple(row.get(col) for col in ISS_COLUMNS) for row in rows],
        )
        return conn.total_changes - before

    # ------------------------------------------------------------------ #
    # Выгрузка дня в Parquet
    # ------------------------------------------------------------------ #
    def staged_feed_dates(self, market: str) -> set[str]:
        with self.session() as conn:
            cur = conn.execute(
                "SELECT DISTINCT feed_date FROM iss_trades WHERE market = ?", (market,)
            )
            return {str(r[0]) for r in cur.fetchall()}

    def parquet_path(self, market: str, feed_date: str) -> Path:
        return self._parquet_dir / market / f"{feed_date}.parquet"

    def parquet_feed_dates(self, market: str) -> set[str]:
        directory = self._parquet_dir / market
        if not directory.exists():
            return set()
        return {p.stem for p in directory.glob("*.parquet")}

    def finalize_feed_day(self, market: str, feed_date: str) -> Path | None:
        """Выгружает ленту дня из SQLite в Parquet и удаляет её из SQLite.

        Уже существующий Parquet дня сначала возвращается в SQLite, поэтому
        повторная выгрузка (например, после импорта сырых файлов) объединяет
        данные без дублей. Файл пишется частями во временный путь и подменяет
        старый только после проверки числа строк; иначе
        :class:`DataCorruptionError`, строки в SQLite остаются.
        """
        path = self.parquet_path(market, feed_date)
        if path.exists():
            for batch in pq.ParquetFile(path).iter_batches(batch_size=_ISS_EXPORT_CHUNK):
                self.stage_rows(self._rows_from_arrow(batch.to_pylist()))
        with self.session() as conn:
            total = int(
                conn.execute(
                    "SELECT COUNT(*) FROM iss_trades WHERE market = ? AND feed_date = ?",
                    (market, feed_date),
                ).fetchone()[0]
            )
            if total == 0:
                return None
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".parquet.tmp")
            cur = conn.execute(
                f"SELECT {', '.join(ISS_COLUMNS)} FROM iss_trades"
                " WHERE market = ? AND feed_date = ? ORDER BY rowid",
                (market, feed_date),
            )
            with pq.ParquetWriter(tmp, _ISS_ARROW_SCHEMA, compression="snappy") as writer:
                while chunk := cur.fetchmany(_ISS_EXPORT_CHUNK):
                    writer.write_table(_iss_arrow_table(chunk))
            written = pq.read_metadata(tmp).num_rows
            if written != total:
                tmp.unlink(missing_ok=True)
                raise DataCorruptionError(
                    f"Лента ISS {market} {feed_date}: записано {written} строк из {total}"
                )
            tmp.replace(path)
            conn.execute(
                "DELETE FROM iss_trades WHERE market = ? AND feed_date = ?", (market, feed_date)
            )
            conn.commit()
        logger.info("Лента ISS %s за %s выгружена в %s (%d строк)", market, feed_date, path, total)
        return path

    @staticmethod
    def _rows_from_arrow(records: list[dict[str, Any]]) -> list[dict[str, object]]:
        for rec in records:
            ts = rec["timestamp"]
            rec["timestamp"] = ts.isoformat() if isinstance(ts, datetime) else str(ts)
        return cast(list[dict[str, object]], records)

    # ------------------------------------------------------------------ #
    # Чтение для проверки полноты
    # ------------------------------------------------------------------ #
    def _parquet_paths_since(self, market: str, since: str) -> list[Path]:
        return [
            self.parquet_path(market, d)
            for d in sorted(self.parquet_feed_dates(market))
            if d >= since
        ]

    def trade_dates(self, market: str, since: str) -> set[str]:
        """Торговые дни (``TRADEDATE``) в лентах с ``feed_date`` не раньше ``since``."""
        dates: set[str] = set()
        for path in self._parquet_paths_since(market, since):
            column = pq.read_table(path, columns=["trade_date"]).column("trade_date")
            dates.update(str(v) for v in column.unique().to_pylist())
        with self.session() as conn:
            cur = conn.execute(
                "SELECT DISTINCT trade_date FROM iss_trades WHERE market = ? AND feed_date >= ?",
                (market, since),
            )
            dates.update(str(r[0]) for r in cur.fetchall())
        return dates

    def count_trades(self, market: str, trade_date: str, board: str, since: str) -> dict[str, int]:
        """Число сделок по бумагам за торговый день в режиме ``board`` (лента + Parquet).

        Сделка из лент нескольких дат считается один раз (SPEC-0003 G-4).
        """
        frames: list[pd.DataFrame] = []
        for path in self._parquet_paths_since(market, since):
            table = pq.read_table(
                path,
                columns=["secid", "tradeno"],
                filters=[("trade_date", "=", trade_date), ("board", "=", board)],
            )
            frames.append(table.to_pandas())
        with self.session() as conn:
            rows = conn.execute(
                "SELECT secid, tradeno FROM iss_trades"
                " WHERE market = ? AND trade_date = ? AND board = ?",
                (market, trade_date, board),
            ).fetchall()
        frames.append(pd.DataFrame(rows, columns=["secid", "tradeno"]))
        frames = [f for f in frames if not f.empty]
        if not frames:
            return {}
        # SPEC-0003 G-4: ключ (secid, tradeno) — во всей ленте рынка, не только в ленте даты.
        trades = pd.concat(frames, ignore_index=True).astype({"secid": str, "tradeno": "int64"})
        trades = trades.drop_duplicates(["secid", "tradeno"])
        return {str(k): int(v) for k, v in trades["secid"].value_counts().items()}

    # ------------------------------------------------------------------ #
    # Чтение для сверки (SPEC-0005)
    # ------------------------------------------------------------------ #
    def feed_bounds(self, market: str) -> tuple[datetime, datetime] | None:
        """Первая и последняя сделка текущей ленты рынка в SQLite (UTC)."""
        state = self.feed_state(market)
        if state is None:
            return None
        sql = (
            "SELECT timestamp FROM iss_trades WHERE market = ? AND feed_date = ?"
            " ORDER BY timestamp {} LIMIT 1"
        )
        params = (market, state["feed_date"])
        with self.session() as conn:
            first = conn.execute(sql.format("ASC"), params).fetchone()
            last = conn.execute(sql.format("DESC"), params).fetchone()
        if first is None or last is None:
            return None
        return (
            datetime.fromisoformat(str(first[0])).astimezone(UTC),
            datetime.fromisoformat(str(last[0])).astimezone(UTC),
        )

    def read_trades(
        self, market: str, secid: str, board: str, start: datetime, end: datetime
    ) -> list[tuple[int, str, float, int, str]]:
        """Сделки бумаги за [start, end): ``(TRADENO, время, цена, количество, сторона)``.

        Читается SQLite (текущая лента) и Parquet лент, выгруженных за
        соседние дни (после смены дня в ISS). Сделка из лент нескольких дат —
        один раз (SPEC-0003 G-4).
        """
        out: list[tuple[int, str, float, int, str]] = []
        with self.session() as conn:
            out.extend(
                (int(r[0]), str(r[1]), float(r[2]), int(r[3]), str(r[4]))
                for r in conn.execute(
                    "SELECT tradeno, timestamp, price, quantity, direction FROM iss_trades"
                    " WHERE market = ? AND secid = ? AND board = ?"
                    " AND timestamp >= ? AND timestamp < ?",
                    (market, secid, board, start.isoformat(), end.isoformat()),
                ).fetchall()
            )
        days = {(start + pd.Timedelta(days=k)).strftime("%Y-%m-%d") for k in (-3, -2, -1, 0, 1)}
        for feed_date in sorted(days & self.parquet_feed_dates(market)):
            # В ленте дня D только сделки до конца D по МСК: окно позже — файл не нужен
            # (SPEC-0005: сверка не должна перечитывать Parquet на каждом проходе).
            feed_end = pd.Timestamp(feed_date, tz="Europe/Moscow") + pd.Timedelta(days=1)
            if start >= feed_end:
                continue
            table = pq.read_table(
                self.parquet_path(market, feed_date),
                columns=["tradeno", "timestamp", "price", "quantity", "direction"],
                filters=[("secid", "=", secid), ("board", "=", board)],
            )
            for rec in table.to_pylist():
                ts = rec["timestamp"]
                if start <= ts < end:
                    out.append(
                        (
                            int(rec["tradeno"]),
                            ts.isoformat(timespec="microseconds"),
                            float(rec["price"]),
                            int(rec["quantity"]),
                            str(rec["direction"]),
                        )
                    )
        return _first_per_tradeno(out, key=lambda row: row[0])

    # ------------------------------------------------------------------ #
    # Открытый интерес по ленте FORTS (SPEC-0007)
    # ------------------------------------------------------------------ #
    def read_oi_trades(
        self, secid: str, start: datetime, end: datetime
    ) -> list[tuple[str, int, int]]:
        """Сделки контракта FORTS за [start, end) в порядке заключения:
        ``(время ISO UTC, количество, OPENPOSITION после сделки)``.

        Порядок — ``RECNO``; у строк до появления колонки — порядок вставки
        (лента читается последовательно). Parquet — порядок строк файла.
        Сделка из лент нескольких дат — один раз (SPEC-0003 G-4).
        """
        rows: list[tuple[int, str, int, int]] = []
        days = {(start + pd.Timedelta(days=k)).strftime("%Y-%m-%d") for k in range(-1, 2)}
        for feed_date in sorted(days & self.parquet_feed_dates("forts")):
            table = pq.read_table(
                self.parquet_path("forts", feed_date),
                columns=["tradeno", "timestamp", "quantity", "open_position"],
                filters=[("secid", "=", secid), ("board", "=", "RFUD")],
            )
            for rec in table.to_pylist():
                ts = rec["timestamp"]
                if start <= ts < end and rec["open_position"] is not None:
                    rows.append(
                        (
                            int(rec["tradeno"]),
                            ts.isoformat(timespec="microseconds"),
                            int(rec["quantity"]),
                            int(rec["open_position"]),
                        )
                    )
        with self.session() as conn:
            rows.extend(
                (int(r[0]), str(r[1]), int(r[2]), int(r[3]))
                for r in conn.execute(
                    "SELECT tradeno, timestamp, quantity, open_position FROM iss_trades"
                    " WHERE market = 'forts' AND secid = ? AND board = 'RFUD'"
                    " AND timestamp >= ? AND timestamp < ? AND open_position IS NOT NULL"
                    " ORDER BY COALESCE(recno, rowid)",
                    (secid, start.isoformat(), end.isoformat()),
                ).fetchall()
            )
        return [(ts, qty, oi) for _, ts, qty, oi in _first_per_tradeno(rows, key=lambda r: r[0])]

    # ------------------------------------------------------------------ #
    # Дневные итоги биржи и лента торгового дня (SPEC-0006)
    # ------------------------------------------------------------------ #
    def cached_totals(self, market: str, trade_date: str) -> dict[str, tuple[int, float]] | None:
        """Итоги рынка за дату из кэша; ``None`` — дата не кэширована, ``{}`` — неторговая."""
        with self.session() as conn:
            flag = conn.execute(
                "SELECT trading FROM iss_trading_dates WHERE market = ? AND trade_date = ?",
                (market, trade_date),
            ).fetchone()
            if flag is None:
                return None
            rows = conn.execute(
                "SELECT secid, numtrades, volume FROM iss_day_totals"
                " WHERE market = ? AND trade_date = ?",
                (market, trade_date),
            ).fetchall()
        return {str(r[0]): (int(r[1]), float(r[2])) for r in rows}

    def save_totals(
        self, market: str, trade_date: str, totals: dict[str, tuple[int, float]]
    ) -> None:
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                conn.execute(
                    "INSERT OR REPLACE INTO iss_trading_dates (market, trade_date, trading)"
                    " VALUES (?, ?, ?)",
                    (market, trade_date, int(bool(totals))),
                )
                conn.executemany(
                    "INSERT OR REPLACE INTO iss_day_totals"
                    " (market, trade_date, secid, numtrades, volume) VALUES (?, ?, ?, ?, ?)",
                    [(market, trade_date, k, n, v) for k, (n, v) in totals.items()],
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def tape_day(
        self,
        market: str,
        secid: str,
        board: str,
        trade_date: str,
        before: datetime | None = None,
        since: datetime | None = None,
    ) -> tuple[int, float]:
        """Число сделок и объём бумаги в ленте ISS за торговый день (``trade_date``).

        ``before`` / ``since`` — только сделки в [since, before) (голова дня и
        хвосты, SPEC-0011). Сделка из лент нескольких дат — один раз (SPEC-0003 G-4).
        """
        sql = (
            "SELECT tradeno, quantity FROM iss_trades"
            " WHERE market = ? AND secid = ? AND board = ? AND trade_date = ?"
        )
        params: list[object] = [market, secid, board, trade_date]
        filters: list[tuple[str, str, object]] = [
            ("secid", "=", secid),
            ("board", "=", board),
            ("trade_date", "=", trade_date),
        ]
        if before is not None:
            sql += " AND timestamp < ?"
            params.append(before.astimezone(UTC).isoformat(timespec="microseconds"))
            filters.append(("timestamp", "<", pd.Timestamp(before).tz_convert("UTC")))
        if since is not None:
            sql += " AND timestamp >= ?"
            params.append(since.astimezone(UTC).isoformat(timespec="microseconds"))
            filters.append(("timestamp", ">=", pd.Timestamp(since).tz_convert("UTC")))
        rows: list[tuple[int, int]] = []
        for path in self._near_feed_paths(market, trade_date):
            table = pq.read_table(path, columns=["tradeno", "quantity"], filters=filters)
            rows.extend(
                (int(t), int(q or 0))
                for t, q in zip(
                    table.column("tradeno").to_pylist(),
                    table.column("quantity").to_pylist(),
                    strict=True,
                )
            )
        with self.session() as conn:
            rows.extend((int(r[0]), int(r[1] or 0)) for r in conn.execute(sql, params).fetchall())
        unique = _first_per_tradeno(rows, key=lambda r: r[0])
        return len(unique), float(sum(q for _, q in unique))

    def tape_cutoff(self, market: str, trade_date: str) -> datetime | None:
        """Срез ленты рынка за торговый день: время последней сделки с этим ``trade_date``.

        Бесплатный ISS после полуночи не публикует последние минуты вечерней
        сессии (SPEC-0011), поэтому лента дня кончается раньше торгов.
        """
        cutoffs = self.tape_cutoffs(market, trade_date)
        return max(cutoffs.values()) if cutoffs else None

    def tape_cutoffs(self, market: str, trade_date: str) -> dict[str, datetime]:
        """Срез ленты рынка за торговый день по календарным дням МСК:
        ``{день МСК: время последней сделки с этим trade_date в этот день}``.

        Торговый день FORTS включает сессии выходного и праздничного дня; если
        такая сессия идёт до полуночи, лента обрывается и внутри торгового дня
        (SPEC-0011, хвост внутри торгового дня).
        """
        out: dict[str, datetime] = {}

        def keep(day: str, ts: datetime) -> None:
            if day not in out or ts > out[day]:
                out[day] = ts

        with self.session() as conn:
            # МСК = UTC+3 круглый год (без перехода на летнее время с 2014).
            for day, last in conn.execute(
                "SELECT date(timestamp, '+3 hours'), MAX(timestamp) FROM iss_trades"
                " WHERE market = ? AND trade_date = ? GROUP BY 1",
                (market, trade_date),
            ).fetchall():
                keep(str(day), datetime.fromisoformat(str(last)).astimezone(UTC))
        for path in self._near_feed_paths(market, trade_date):
            table = pq.read_table(
                path, columns=["timestamp"], filters=[("trade_date", "=", trade_date)]
            )
            if not table.num_rows:
                continue
            ts = pd.to_datetime(table.column("timestamp").to_pandas(), utc=True)
            last = ts.groupby(ts.dt.tz_convert("Europe/Moscow").dt.date).max()
            for day, value in last.items():
                keep(str(day), pd.Timestamp(value).to_pydatetime().astimezone(UTC))
        return out

    def tape_volumes(
        self,
        market: str,
        board: str,
        trade_date: str,
        since: datetime | None = None,
        before: datetime | None = None,
    ) -> dict[str, float]:
        """Объём ленты ISS по бумагам за торговый день (``{secid: контрактов}``, SPEC-0014).

        ``since`` / ``before`` — только сделки в [since, before) (календарный день
        внутри торгового). Сделка из лент нескольких дат считается один раз
        (SPEC-0003 G-4).
        """
        filters: list[tuple[str, str, object]] = [
            ("trade_date", "=", trade_date),
            ("board", "=", board),
        ]
        sql = (
            "SELECT secid, tradeno, quantity FROM iss_trades"
            " WHERE market = ? AND trade_date = ? AND board = ?"
        )
        params: list[object] = [market, trade_date, board]
        if since is not None:
            filters.append(("timestamp", ">=", pd.Timestamp(since).tz_convert("UTC")))
            sql += " AND timestamp >= ?"
            params.append(since.astimezone(UTC).isoformat(timespec="microseconds"))
        if before is not None:
            filters.append(("timestamp", "<", pd.Timestamp(before).tz_convert("UTC")))
            sql += " AND timestamp < ?"
            params.append(before.astimezone(UTC).isoformat(timespec="microseconds"))
        frames: list[pd.DataFrame] = []
        for path in self._near_feed_paths(market, trade_date):
            table = pq.read_table(path, columns=["secid", "tradeno", "quantity"], filters=filters)
            frames.append(table.to_pandas())
        with self.session() as conn:
            rows = conn.execute(sql, params).fetchall()
        frames.append(pd.DataFrame(rows, columns=["secid", "tradeno", "quantity"]))
        frames = [f for f in frames if not f.empty]
        if not frames:
            return {}
        trades = pd.concat(frames, ignore_index=True)
        trades = trades.astype({"secid": str, "tradeno": "int64"})
        trades = trades.drop_duplicates(["secid", "tradeno"])
        sums = trades["quantity"].fillna(0).groupby(trades["secid"]).sum()
        return {str(k): float(v) for k, v in sums.items()}

    def _near_feed_paths(self, market: str, trade_date: str) -> list[Path]:
        """Parquet лент, где могут быть сделки торгового дня (выходные — в ленте понедельника)."""
        day = pd.Timestamp(trade_date)
        near = {(day + pd.Timedelta(days=k)).strftime("%Y-%m-%d") for k in range(-4, 2)}
        return [
            self.parquet_path(market, d) for d in sorted(near & self.parquet_feed_dates(market))
        ]

    # ------------------------------------------------------------------ #
    # Статусы полноты и служебные флаги
    # ------------------------------------------------------------------ #
    # ------------------------------------------------------------------ #
    # Календарь торговых дней (SPEC-0012)
    # ------------------------------------------------------------------ #
    def save_calendar(
        self,
        market: str,
        days: Sequence[tuple[str, int, str | None, str | None]],
        week: Sequence[tuple[int, int, str | None, str | None]],
        loaded_at: str,
    ) -> None:
        """Исключения ``(день, торговый, начало, конец)`` и недельный шаблон — одной
        транзакцией. Даты, которых нет в ответе, не удаляются (SPEC-0012 G-1)."""
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                conn.executemany(
                    "INSERT OR REPLACE INTO iss_calendar"
                    " (market, day, is_work_day, start_time, stop_time, loaded_at)"
                    " VALUES (?, ?, ?, ?, ?, ?)",
                    [(market, d, int(w), a, b, loaded_at) for d, w, a, b in days],
                )
                if week:
                    conn.execute("DELETE FROM iss_week_timetable WHERE market = ?", (market,))
                    conn.executemany(
                        "INSERT INTO iss_week_timetable"
                        " (market, week_day, is_work_day, start_time, stop_time)"
                        " VALUES (?, ?, ?, ?, ?)",
                        [(market, int(k), int(w), a, b) for k, w, a, b in week],
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def replace_sessions(
        self,
        market: str,
        day: str,
        source: str,
        exchange: str,
        rows: Sequence[tuple[str, str | None, datetime, datetime]],
        loaded_at: str,
    ) -> None:
        """Интервалы дня ``(kind, regime, начало, конец)`` источника — заменяют прежние."""
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                conn.execute(
                    "DELETE FROM trading_sessions WHERE market = ? AND day = ? AND source = ?",
                    (market, day, source),
                )
                conn.executemany(
                    "INSERT OR REPLACE INTO trading_sessions (market, day, kind, regime,"
                    " start_utc, end_utc, source, exchange, loaded_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        (market, day, kind, regime, start.astimezone(UTC).isoformat(),
                         end.astimezone(UTC).isoformat(), source, exchange, loaded_at)
                        for kind, regime, start, end in rows
                    ],
                )  # fmt: skip
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def sessions(
        self, market: str, day: str, source: str = "tinvest"
    ) -> list[tuple[str, str | None, datetime, datetime]]:
        """Интервалы дня источника: ``(kind, regime, начало, конец)`` по времени начала."""
        with self.session() as conn:
            rows = conn.execute(
                "SELECT kind, regime, start_utc, end_utc FROM trading_sessions"
                " WHERE market = ? AND day = ? AND source = ? ORDER BY start_utc",
                (market, day, source),
            ).fetchall()
        return [
            (str(k), None if r is None else str(r), datetime.fromisoformat(str(a)),
             datetime.fromisoformat(str(b)))
            for k, r, a, b in rows
        ]  # fmt: skip

    def session_end(self, market: str, day: str) -> datetime | None:
        """Конец последней торговой сессии дня по расписанию T-Invest (SPEC-0012)."""
        with self.session() as conn:
            row = conn.execute(
                "SELECT MAX(end_utc) FROM trading_sessions WHERE market = ? AND day = ?"
                " AND source = 'tinvest' AND regime IS NOT NULL AND regime != 'auction'",
                (market, day),
            ).fetchone()
        return None if row is None or row[0] is None else datetime.fromisoformat(str(row[0]))

    def calendar_day(self, market: str, day: str) -> int | None:
        """``is_work_day`` исключения за дату или ``None``."""
        with self.session() as conn:
            row = conn.execute(
                "SELECT is_work_day FROM iss_calendar WHERE market = ? AND day = ?", (market, day)
            ).fetchone()
        return None if row is None else int(row[0])

    def week_timetable(self, market: str) -> dict[int, int]:
        """Недельный шаблон: ``{день недели 1..7: is_work_day}``."""
        with self.session() as conn:
            rows = conn.execute(
                "SELECT week_day, is_work_day FROM iss_week_timetable WHERE market = ?", (market,)
            ).fetchall()
        return {int(k): int(w) for k, w in rows}

    def calendar_span(self, market: str) -> tuple[str, str, int] | None:
        """Первая и последняя дата исключений и их число."""
        with self.session() as conn:
            row = conn.execute(
                "SELECT MIN(day), MAX(day), COUNT(*) FROM iss_calendar WHERE market = ?", (market,)
            ).fetchone()
        return None if row is None or row[0] is None else (str(row[0]), str(row[1]), int(row[2]))

    def set_day_status(self, market: str, day: str, kind: str, status: str, detail: str) -> None:
        with self.session() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO iss_day_status"
                " (market, day, kind, status, detail, checked_at) VALUES (?, ?, ?, ?, ?, ?)",
                (market, day, kind, status, detail, datetime.now(UTC).isoformat()),
            )
            conn.commit()

    def day_status(self, market: str, day: str, kind: str) -> str | None:
        with self.session() as conn:
            row = conn.execute(
                "SELECT status FROM iss_day_status WHERE market = ? AND day = ? AND kind = ?",
                (market, day, kind),
            ).fetchone()
        return None if row is None else str(row[0])

    def get_meta(self, key: str) -> str | None:
        with self.session() as conn:
            row = conn.execute("SELECT value FROM iss_meta WHERE key = ?", (key,)).fetchone()
        return None if row is None else str(row[0])

    def set_meta(self, key: str, value: str) -> None:
        with self.session() as conn:
            conn.execute("INSERT OR REPLACE INTO iss_meta (key, value) VALUES (?, ?)", (key, value))
            conn.commit()


_ISS_ARROW_SCHEMA = pa.schema(
    [
        ("market", pa.string()),
        ("feed_date", pa.string()),
        ("secid", pa.string()),
        ("board", pa.string()),
        ("tradeno", pa.int64()),
        ("timestamp", pa.timestamp("us", tz="UTC")),
        ("trade_date", pa.string()),
        ("price", pa.float64()),
        ("quantity", pa.int64()),
        ("direction", pa.string()),
        ("period", pa.string()),
        ("session", pa.string()),
        ("open_position", pa.int64()),
        ("off_market", pa.int64()),
        ("recno", pa.int64()),
    ]
)


def _iss_arrow_table(chunk: list[tuple[Any, ...]]) -> pa.Table:
    columns = list(zip(*chunk, strict=True))
    arrays: dict[str, Any] = {}
    for idx, name in enumerate(ISS_COLUMNS):
        values = list(columns[idx])
        if name == "timestamp":
            arrays[name] = pd.to_datetime(values, utc=True, format="ISO8601")
        else:
            arrays[name] = values
    return pa.Table.from_pydict(arrays, schema=_ISS_ARROW_SCHEMA)


class OutboxMixin:
    """Outbox событий для Redis Stream (SPEC-0008 G-5, SPEC-0018 G-5): таблицы
    ``outbox`` и ``meta``; порядок публикации — ``seq``."""

    def session(self) -> AbstractContextManager[sqlite3.Connection]:  # pragma: no cover
        raise NotImplementedError

    @staticmethod
    def _ensure_outbox_schema(conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox (
                seq             INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id        TEXT NOT NULL UNIQUE,
                event_json      TEXT NOT NULL,
                created_at      TEXT NOT NULL,
                attempts        INTEGER NOT NULL DEFAULT 0,
                next_attempt_at TEXT NOT NULL,
                delivered_at    TEXT,
                last_error      TEXT
            )
            """
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox (delivered_at, seq)")
        conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")

    # ------------------------------------------------------------------ #
    # Outbox
    # ------------------------------------------------------------------ #
    @staticmethod
    def _enqueue(conn: sqlite3.Connection, event_id: str, event_json: str, now: str) -> None:
        conn.execute(
            "INSERT OR IGNORE INTO outbox (event_id, event_json, created_at, next_attempt_at)"
            " VALUES (?, ?, ?, ?)",
            (event_id, event_json, now, now),
        )

    def enqueue_events(
        self, events: Sequence[tuple[str, str]], now: str, meta: dict[str, str] | None = None
    ) -> None:
        """События ``(event_id, json)`` в outbox и курсоры ``meta`` — одной транзакцией."""
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                for event_id, event_json in events:
                    self._enqueue(conn, event_id, event_json, now)
                for key, value in (meta or {}).items():
                    conn.execute(
                        "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)", (key, value)
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def due_events(self, now: str, limit: int = 100) -> list[tuple[int, str, str, int]]:
        """Недоставленные события по порядку: ``(seq, event_id, json, попыток)``.

        Выдаются подряд с самого раннего; если оно ещё ждёт повтора, не выдаётся
        ничего — порядок публикации сохраняется (итог — после своего сигнала).
        """
        with self.session() as conn:
            rows = conn.execute(
                "SELECT seq, event_id, event_json, attempts, next_attempt_at FROM outbox"
                " WHERE delivered_at IS NULL ORDER BY seq LIMIT ?",
                (limit,),
            ).fetchall()
        if not rows or str(rows[0][4]) > now:
            return []
        return [(int(r[0]), str(r[1]), str(r[2]), int(r[3])) for r in rows]

    def mark_delivered(self, seq: int, now: str) -> None:
        with self.session() as conn:
            conn.execute(
                "UPDATE outbox SET delivered_at = ?, attempts = attempts + 1, last_error = NULL"
                " WHERE seq = ?",
                (now, seq),
            )
            conn.commit()

    def defer_event(self, seq: int, error: str, next_attempt_at: str) -> None:
        with self.session() as conn:
            conn.execute(
                "UPDATE outbox SET attempts = attempts + 1, last_error = ?, next_attempt_at = ?"
                " WHERE seq = ?",
                (error[:500], next_attempt_at, seq),
            )
            conn.commit()

    def outbox_backlog(self) -> int:
        with self.session() as conn:
            row = conn.execute("SELECT COUNT(*) FROM outbox WHERE delivered_at IS NULL").fetchone()
        return int(row[0])

    def purge_outbox_before(self, cutoff: str) -> None:
        """Доставленные события старше ``cutoff`` (срок хранения потока)."""
        with self.session() as conn:
            conn.execute(
                "DELETE FROM outbox WHERE delivered_at IS NOT NULL AND created_at < ?", (cutoff,)
            )
            conn.commit()

    def get_meta(self, key: str) -> str | None:
        with self.session() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return None if row is None else str(row[0])

    def meta_items(self) -> dict[str, str]:
        """Все курсоры ``meta`` одним чтением."""
        with self.session() as conn:
            rows = conn.execute("SELECT key, value FROM meta").fetchall()
        return {str(r[0]): str(r[1]) for r in rows}

    def set_meta(self, key: str, value: str) -> None:
        with self.session() as conn:
            conn.execute("INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)", (key, value))
            conn.commit()


class SignalRepository(OutboxMixin):
    """Сигналы и outbox событий для робота (SPEC-0008): ``_sqlite/_signals.sqlite3``.

    ``signals`` — выданные сигналы и их итог проверки; ``outbox`` — события в
    порядке записи (``seq``), которые публикатор отправляет в Redis Stream
    (at-least-once, G-5). Сигнал и его событие пишутся одной транзакцией.
    """

    def __init__(self, repo_path: Path) -> None:
        sqlite_dir = repo_path / "_sqlite"
        sqlite_dir.mkdir(parents=True, exist_ok=True)
        self._db_path = sqlite_dir / "_signals.sqlite3"

    @contextmanager
    def session(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self._db_path, timeout=30)
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=FULL;")  # событие не должно теряться (G-5)
            conn.execute("PRAGMA busy_timeout=15000;")
            self._ensure_schema(conn)
            yield conn
        finally:
            conn.close()

    @staticmethod
    def _ensure_schema(conn: sqlite3.Connection) -> None:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS signals (
                signal_id       TEXT PRIMARY KEY,
                ticker          TEXT NOT NULL,
                event_type      TEXT NOT NULL,
                class           TEXT NOT NULL,
                direction       TEXT NOT NULL,
                window_from     TEXT NOT NULL,
                window_to       TEXT NOT NULL,
                verify_deadline TEXT NOT NULL,
                status          TEXT NOT NULL,
                outcome         TEXT,
                reason          TEXT,
                event_json      TEXT NOT NULL,
                emitted_at      TEXT NOT NULL,
                resolved_at     TEXT
            )
            """
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_signals_status ON signals (status)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_signals_window ON signals (window_to)")
        OutboxMixin._ensure_outbox_schema(conn)

    # ------------------------------------------------------------------ #
    # Сигналы
    # ------------------------------------------------------------------ #
    def add_signal(self, signal: dict[str, object], event_json: str, now: str) -> None:
        """Сигнал (``PENDING``) и его событие в outbox — одной транзакцией."""
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                conn.execute(
                    "INSERT OR IGNORE INTO signals (signal_id, ticker, event_type, class,"
                    " direction, window_from, window_to, verify_deadline, status, event_json,"
                    " emitted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?)",
                    (
                        signal["signal_id"],
                        signal["ticker"],
                        signal["event_type"],
                        signal["class"],
                        signal["direction"],
                        signal["window_from"],
                        signal["window_to"],
                        signal["verify_deadline"],
                        event_json,
                        now,
                    ),
                )
                self._enqueue(conn, str(signal["signal_id"]), event_json, now)
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def add_suppressed(
        self, signal: dict[str, object], reason: str, event_json: str, now: str
    ) -> None:
        """Отсеянный сигнал (G-3): только для статистики, в outbox не попадает."""
        with self.session() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO signals (signal_id, ticker, event_type, class,"
                " direction, window_from, window_to, verify_deadline, status, reason,"
                " event_json, emitted_at, resolved_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'SUPPRESSED', ?, ?, ?, ?)",
                (
                    signal["signal_id"],
                    signal["ticker"],
                    signal["event_type"],
                    signal["class"],
                    signal["direction"],
                    signal["window_from"],
                    signal["window_to"],
                    signal["verify_deadline"],
                    reason,
                    event_json,
                    now,
                    now,
                ),
            )
            conn.commit()

    def pending_signals(self) -> list[dict[str, object]]:
        """Сигналы без итога проверки, по времени окна."""
        with self.session() as conn:
            cur = conn.execute(
                "SELECT signal_id, ticker, event_type, class, direction, window_from, window_to,"
                " verify_deadline, event_json FROM signals WHERE status = 'PENDING'"
                " ORDER BY window_to"
            )
            names = [c[0] for c in cur.description]
            return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]

    def resolve_signal(
        self,
        signal_id: str,
        status: str,
        outcome: str | None,
        reason: str | None,
        event_id: str,
        event_json: str,
        now: str,
    ) -> bool:
        """Итог проверки и его событие — одной транзакцией; ``False`` — итог уже был (G-4)."""
        with self.session() as conn:
            conn.execute("BEGIN TRANSACTION;")
            try:
                cur = conn.execute(
                    "UPDATE signals SET status = ?, outcome = ?, reason = ?, resolved_at = ?"
                    " WHERE signal_id = ? AND status = 'PENDING'",
                    (status, outcome, reason, now, signal_id),
                )
                if cur.rowcount != 1:
                    conn.rollback()
                    return False
                self._enqueue(conn, event_id, event_json, now)
                conn.commit()
                return True
            except Exception:
                conn.rollback()
                raise

    def read_signals(self, start: str, end: str, ticker: str | None = None) -> pd.DataFrame:
        """Сигналы с концом окна в ``[start, end)``."""
        sql = (
            "SELECT signal_id, ticker, event_type, class, direction, window_from, window_to,"
            " verify_deadline, status, outcome, reason, emitted_at, resolved_at, event_json"
            " FROM signals WHERE window_to >= ? AND window_to < ?"
        )
        params: list[str] = [start, end]
        if ticker is not None:
            sql += " AND ticker = ?"
            params.append(ticker)
        with self.session() as conn:
            return pd.read_sql_query(sql + " ORDER BY window_to", conn, params=tuple(params))

    def exists(self) -> bool:
        """Есть ли база сигналов: API чтения (SPEC-0016 G-1) её не создаёт."""
        return self._db_path.exists()

    @staticmethod
    def _signal_filter(
        start: str,
        end: str,
        tickers: Sequence[str] = (),
        types: Sequence[str] = (),
        statuses: Sequence[str] = (),
        secids: Sequence[str] = (),
    ) -> tuple[str, list[str]]:
        where = "window_to >= ? AND window_to < ?"
        params: list[str] = [start, end]
        for column, values in (
            ("ticker", tickers),
            ("event_type", types),
            ("status", statuses),
            ("json_extract(event_json, '$.secid')", secids),
        ):
            if values:
                where += f" AND {column} IN ({', '.join('?' * len(values))})"
                params.extend(values)
        return where, params

    def query_signals(
        self,
        start: str,
        end: str,
        *,
        tickers: Sequence[str] = (),
        types: Sequence[str] = (),
        statuses: Sequence[str] = (),
        secids: Sequence[str] = (),
        before: tuple[str, str] | None = None,
        limit: int = 200,
    ) -> pd.DataFrame:
        """Сигналы с концом окна в ``[start, end)`` по фильтрам, новые сверху (SPEC-0016).

        Страница — по ключу (``window_to``, ``signal_id``): ``before`` — ключ
        последней строки предыдущей страницы.
        """
        where, params = self._signal_filter(start, end, tickers, types, statuses, secids)
        if before is not None:
            where += " AND (window_to < ? OR (window_to = ? AND signal_id < ?))"
            params.extend([before[0], before[0], before[1]])
        sql = (
            "SELECT signal_id, ticker, event_type, class, direction, window_from, window_to,"
            " verify_deadline, status, outcome, reason, emitted_at, resolved_at, event_json"
            f" FROM signals WHERE {where} ORDER BY window_to DESC, signal_id DESC LIMIT ?"
        )
        with self.session() as conn:
            return pd.read_sql_query(sql, conn, params=[*params, str(limit)])

    def count_signals(
        self,
        start: str,
        end: str,
        *,
        tickers: Sequence[str] = (),
        types: Sequence[str] = (),
        statuses: Sequence[str] = (),
        secids: Sequence[str] = (),
    ) -> list[tuple[str, str | None, int]]:
        """Число сигналов окна по ``(статус, причина)`` с теми же фильтрами (SPEC-0016)."""
        where, params = self._signal_filter(start, end, tickers, types, statuses, secids)
        with self.session() as conn:
            rows = conn.execute(
                f"SELECT status, reason, COUNT(*) FROM signals WHERE {where}"
                " GROUP BY status, reason",
                params,
            ).fetchall()
        return [(str(r[0]), None if r[1] is None else str(r[1]), int(r[2])) for r in rows]

    def purge_before(self, cutoff: str) -> None:
        """Хранение 90 суток: сигналы с итогом и доставленные события старше ``cutoff``."""
        with self.session() as conn:
            conn.execute(
                "DELETE FROM signals WHERE status != 'PENDING' AND window_to < ?", (cutoff,)
            )
            conn.execute(
                "DELETE FROM outbox WHERE delivered_at IS NOT NULL AND created_at < ?", (cutoff,)
            )
            conn.commit()


class BarsRepository(OutboxMixin):
    """Outbox потока кластерных баров (SPEC-0018): ``_sqlite/_bars.sqlite3``.

    ``outbox`` — записи ``cluster.bars`` по порядку ``seq``; ``meta`` — курсоры
    ``prelim:{ticker}:{tf}`` и ``final:{ticker}:{tf}``. Записи баров и сдвиг
    курсора — одной транзакцией (:meth:`OutboxMixin.enqueue_events`).
    """

    def __init__(self, repo_path: Path) -> None:
        sqlite_dir = repo_path / "_sqlite"
        sqlite_dir.mkdir(parents=True, exist_ok=True)
        self._db_path = sqlite_dir / "_bars.sqlite3"

    @contextmanager
    def session(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self._db_path, timeout=30)
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=FULL;")  # запись не должна теряться (G-5)
            conn.execute("PRAGMA busy_timeout=15000;")
            self._ensure_outbox_schema(conn)
            yield conn
        finally:
            conn.close()

    def exists(self) -> bool:
        return self._db_path.exists()

    def purge_before(self, cutoff: str) -> None:
        """Срок хранения ``cluster.bars``: доставленные записи старше ``cutoff``."""
        self.purge_outbox_before(cutoff)
