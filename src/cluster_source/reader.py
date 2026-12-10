"""API чтения для торгового робота: построение footprint-матрицы (кластеров).

:func:`get_cluster_data` объединяет горячий (SQLite) и холодный (Parquet)
источники тиков, округляет цены до шага цены инструмента и строит матрицу
цена x объём с разбивкой по покупателям/продавцам (Delta), как в footprint-
чартах TigerTrade.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta

import numpy as np
import pandas as pd

from cluster_source import cluster_bars as cb
from cluster_source.config import AppConfig, Instrument
from cluster_source.contracts import decided_ticker
from cluster_source.database import IssTapeRepository, MarketDataRepository, SignalRepository

logger = logging.getLogger(__name__)

RESULT_COLUMNS = ["timestamp", "price", "buy_volume", "sell_volume", "delta"]


def _round_price(series: pd.Series, tick_size: float) -> pd.Series:
    return (series / tick_size).round().astype(float) * tick_size


def load_ticks(
    repo: MarketDataRepository, start_time: datetime, end_time: datetime, ticker: str | None = None
) -> pd.DataFrame:
    """Тики ``[start_time, end_time)`` из обоих хранилищ, как их видит робот.

    Источник выбирается по дню (UTC) целиком: за день, у которого есть
    Parquet, берётся Parquet, иначе SQLite. Parquet — архивная копия SQLite
    либо перекачанный официальный архив, поэтому у него приоритет. Так
    сделки не учитываются дважды, а одинаковые сделки не схлопываются.
    SQLite читается только за дни без Parquet (SPEC-0016: чтение SQLite в
    25–50 раз дороже). Колонка ``timestamp`` — UTC.
    """
    ticker = ticker or repo.instrument.storage_name
    if start_time.tzinfo is None:
        start_time = start_time.replace(tzinfo=UTC)
    if end_time.tzinfo is None:
        end_time = end_time.replace(tzinfo=UTC)

    frames: list[pd.DataFrame] = []
    try:
        frames.append(repo.read_parquet(start_time, end_time))
    except Exception as exc:  # pragma: no cover - defensive
        logger.warning("Ошибка чтения Parquet для %s: %s", ticker, exc)

    cold_days = repo.parquet_days_available()
    for seg_start, seg_end in _hot_segments(start_time, end_time, cold_days):
        frames.append(repo.read_ticks(seg_start, seg_end, ticker=ticker))

    non_empty = [f for f in frames if not f.empty]
    if not non_empty:
        return pd.DataFrame(columns=["timestamp", "price", "volume", "direction"])
    df = pd.concat(non_empty, ignore_index=True)
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    return df


def _hot_segments(
    start: datetime, end: datetime, cold_days: set[str]
) -> list[tuple[datetime, datetime]]:
    """Отрезки ``[start, end)`` по дням UTC без Parquet — их читают из SQLite."""
    segments: list[tuple[datetime, datetime]] = []
    day = datetime(start.year, start.month, start.day, tzinfo=UTC)
    while day < end:
        nxt = day + timedelta(days=1)
        if day.strftime("%Y-%m-%d") not in cold_days:
            lo, hi = max(day, start), min(nxt, end)
            if segments and segments[-1][1] == lo:
                segments[-1] = (segments[-1][0], hi)
            else:
                segments.append((lo, hi))
        day = nxt
    return segments


def _instrument_of(config: AppConfig, repo: MarketDataRepository, ticker: str) -> Instrument:
    found = next((i for i in config.instruments if i.storage_name == ticker), None)
    return found if found is not None else repo.instrument


def _prepare(df: pd.DataFrame, tick_size: float) -> pd.DataFrame:
    """Цена — по шагу инструмента, объём покупок / продаж / без стороны."""
    df = df.copy()
    df["price"] = _round_price(df["price"].astype(float), tick_size)
    df["volume"] = df["volume"].astype(int)
    df["direction"] = df["direction"].astype(str).str.upper()
    df["buy_volume"] = np.where(df["direction"] == "BUY", df["volume"], 0)
    df["sell_volume"] = np.where(df["direction"] == "SELL", df["volume"], 0)
    df["unknown_volume"] = df["volume"] - df["buy_volume"] - df["sell_volume"]
    return df


def get_cluster_data(
    config: AppConfig,
    repo: MarketDataRepository,
    ticker: str,
    start_time: datetime,
    end_time: datetime,
    timeframe: str = "5min",
) -> pd.DataFrame:
    """Возвращает footprint-данные для ``ticker`` за [``start_time``, ``end_time``).

    Автоматически объединяет SQLite (свежие) и Parquet (историю): за день,
    у которого есть Parquet-файл, берётся Parquet, иначе SQLite
    (:func:`load_ticks`). Цены округляются до ``tick_size`` инструмента
    перед группировкой. Без сделок в интервале возвращается пустой DataFrame
    с колонками результата.
    """
    tick_size = float(_instrument_of(config, repo, ticker).tick_size)
    df = load_ticks(repo, start_time, end_time, ticker)
    if df.empty:
        return pd.DataFrame(columns=RESULT_COLUMNS)
    df = _prepare(df, tick_size)
    result = (
        df.groupby([pd.Grouper(key="timestamp", freq=timeframe), "price"])
        .agg(
            buy_volume=("buy_volume", "sum"),
            sell_volume=("sell_volume", "sum"),
        )
        .reset_index()
    )
    result["delta"] = result["buy_volume"] - result["sell_volume"]
    result = result.sort_values(["timestamp", "price"]).reset_index(drop=True)
    return result[RESULT_COLUMNS]


# ---------------------------------------------------------------------- #
# Свечи и footprint бара для UI (SPEC-0016)
# ---------------------------------------------------------------------- #
#: Таймфреймы свечей API → частота pandas.
CANDLE_TIMEFRAMES: dict[str, str] = {"1m": "1min", "5m": "5min", "15m": "15min", "1h": "1h"}
CANDLE_COLUMNS = [
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "buy_volume",
    "sell_volume",
    "unknown_volume",
    "delta",
    "trades",
]
LEVEL_COLUMNS = ["price", "buy_volume", "sell_volume", "delta"]


def get_candles(
    config: AppConfig,
    repo: MarketDataRepository,
    ticker: str,
    start_time: datetime,
    end_time: datetime,
    timeframe: str = "5m",
) -> pd.DataFrame:
    """Свечи по тикам ``[start_time, end_time)`` (SPEC-0016 G-6).

    Тики — те же, что у :func:`get_cluster_data` (:func:`load_ticks`), цена
    округлена до шага. Границы баров — по UTC. Объём — в лотах; сделки без
    стороны входят в ``volume`` и ``unknown_volume``, но не в дельту. Бары
    без сделок не возвращаются.
    """
    freq = CANDLE_TIMEFRAMES[timeframe]
    tick_size = float(_instrument_of(config, repo, ticker).tick_size)
    df = load_ticks(repo, start_time, end_time, ticker)
    if df.empty:
        return pd.DataFrame(columns=CANDLE_COLUMNS)
    df = _prepare(df, tick_size).sort_values("timestamp", kind="stable")
    bars = (
        df.groupby(pd.Grouper(key="timestamp", freq=freq, origin="epoch"))
        .agg(
            open=("price", "first"),
            high=("price", "max"),
            low=("price", "min"),
            close=("price", "last"),
            volume=("volume", "sum"),
            buy_volume=("buy_volume", "sum"),
            sell_volume=("sell_volume", "sum"),
            unknown_volume=("unknown_volume", "sum"),
            trades=("volume", "size"),
        )
        .reset_index()
    )
    bars = bars[bars["trades"] > 0].reset_index(drop=True)
    bars["delta"] = bars["buy_volume"] - bars["sell_volume"]
    return bars[CANDLE_COLUMNS]


def empty_totals() -> dict[str, object]:
    """Итоги бара без сделок (:func:`get_footprint`)."""
    return {
        "volume": 0,
        "buy_volume": 0,
        "sell_volume": 0,
        "unknown_volume": 0,
        "delta": 0,
        "poc": None,
        "high": None,
        "low": None,
    }


def get_footprint(
    config: AppConfig,
    repo: MarketDataRepository,
    ticker: str,
    start_time: datetime,
    end_time: datetime,
) -> tuple[pd.DataFrame, dict[str, object]]:
    """Footprint одного бара ``[start_time, end_time)`` целиком и его итоги (SPEC-0016).

    Уровни считаются как в :func:`get_cluster_data` (те же тики и округление),
    но по всему окну, а не по сетке ``pd.Grouper``. Итоги: ``volume``,
    ``buy_volume``, ``sell_volume``, ``unknown_volume``, ``delta``, ``poc``
    (цена с наибольшим объёмом покупок и продаж; при равенстве — нижняя),
    ``high``, ``low``. Объём свечи того же окна = Σ уровней + ``unknown_volume`` (G-6).
    """
    tick_size = float(_instrument_of(config, repo, ticker).tick_size)
    df = load_ticks(repo, start_time, end_time, ticker)
    totals = empty_totals()
    if df.empty:
        return pd.DataFrame(columns=LEVEL_COLUMNS), totals
    df = _prepare(df, tick_size)
    levels = (
        df.groupby("price")
        .agg(buy_volume=("buy_volume", "sum"), sell_volume=("sell_volume", "sum"))
        .reset_index()
        .sort_values("price")
        .reset_index(drop=True)
    )
    levels["delta"] = levels["buy_volume"] - levels["sell_volume"]
    traded = levels["buy_volume"] + levels["sell_volume"]
    buy, sell = int(df["buy_volume"].sum()), int(df["sell_volume"].sum())
    totals.update(
        {
            "volume": int(df["volume"].sum()),
            "buy_volume": buy,
            "sell_volume": sell,
            "unknown_volume": int(df["unknown_volume"].sum()),
            "delta": buy - sell,
            "poc": float(levels["price"].iloc[int(traded.to_numpy().argmax())])
            if traded.max() > 0
            else None,
            "high": float(df["price"].max()),
            "low": float(df["price"].min()),
        }
    )
    return levels[LEVEL_COLUMNS], totals


def get_degraded_minutes(
    repo: MarketDataRepository, start_time: datetime, end_time: datetime
) -> pd.DataFrame:
    """Минуты со статусом ``DEGRADED`` в ``[start_time, end_time)`` (SPEC-0004).

    Колонки: ``minute`` (начало минуты, UTC) и ``reasons`` (причины через
    запятую). Минуты, которых нет в результате, — ``PROVISIONAL``. Сигнал,
    в окне которого есть такая минута, выдавать нельзя (SPEC-0001 G-1).
    """
    if start_time.tzinfo is None:
        start_time = start_time.replace(tzinfo=UTC)
    if end_time.tzinfo is None:
        end_time = end_time.replace(tzinfo=UTC)
    return repo.read_degraded_minutes(start_time, end_time)


def get_data_state(repo: MarketDataRepository) -> dict[str, object]:
    """Текущее состояние данных инструмента: ``state`` (``OK`` / ``DEGRADED``),
    ``reasons`` и ``since`` — момент последнего перехода (SPEC-0004 G-2).

    До первого перехода — ``{"state": "UNKNOWN", ...}``: процесс сбора ещё не
    сообщал о состоянии инструмента.
    """
    state = repo.quality_state()
    if state is None:
        return {"state": "UNKNOWN", "reasons": [], "since": None}
    return state


def get_minute_verdicts(
    repo: MarketDataRepository, start_time: datetime, end_time: datetime
) -> pd.DataFrame:
    """Вердикты сверки с лентой Мосбиржи в ``[start_time, end_time)`` (SPEC-0005).

    Колонки: ``minute`` (UTC), ``status`` (``VERIFIED`` / ``REPAIRED`` / ``GAP``),
    ``stream_n``, ``iss_n``, ``repaired`` (заменено секунд), ``detail``. Минуты
    без сделок вердикта не имеют: раньше :func:`get_verified_until` они сверены.
    """
    if start_time.tzinfo is None:
        start_time = start_time.replace(tzinfo=UTC)
    if end_time.tzinfo is None:
        end_time = end_time.replace(tzinfo=UTC)
    return repo.read_minute_verdicts(start_time, end_time)


def get_verified_until(repo: MarketDataRepository) -> datetime | None:
    """Момент, до которого данные инструмента сверены с лентой Мосбиржи (SPEC-0005)."""
    stored = repo.verified_until()
    return datetime.fromisoformat(stored) if stored else None


def get_day_verdicts(repo: MarketDataRepository) -> pd.DataFrame:
    """Вердикты торговых дней (SPEC-0006): ``FINAL`` / ``MISMATCH`` / ``UNVERIFIABLE``.

    Колонки: ``trade_date``, ``status``, ``ours_n``, ``ref_n``, ``ours_volume``,
    ``ref_volume``, ``reference`` (``iss_totals`` — акции, ``iss_tape`` —
    фьючерсы), ``detail``, ``checked_at``.
    """
    return repo.day_verdicts()


def get_final_days(repo: MarketDataRepository) -> list[date]:
    """Торговые дни со статусом ``FINAL`` — только по ним считаются пороги
    и базовые уровни (SPEC-0001 G-3, SPEC-0006 G-2)."""
    df = repo.day_verdicts()
    return [date.fromisoformat(d) for d in df.loc[df["status"] == "FINAL", "trade_date"]]


#: Окно норм SPEC-0008 по умолчанию, торговых дней.
BASELINE_DAYS = 20


def get_baseline_days(
    repo: MarketDataRepository, n: int = BASELINE_DAYS, allow_archive: bool = True
) -> list[tuple[date, str]]:
    """Дни для расчёта норм (RVOL, перцентили, профили): ``[(торговый день, статус)]``.

    Берутся последние ``n`` дней ``FINAL``; если их меньше ``n`` и
    ``allow_archive`` — окно добирается самыми свежими ``ARCHIVE_CONSISTENT``.
    ``MISMATCH`` / ``UNVERIFIABLE`` не берутся никогда (SPEC-0001 G-3, SPEC-0006).
    """
    df = repo.day_verdicts().sort_values("trade_date", ascending=False)
    final = [
        (date.fromisoformat(d), "FINAL") for d in df.loc[df["status"] == "FINAL", "trade_date"]
    ]
    chosen = final[:n]
    if allow_archive and len(chosen) < n:
        archive = df.loc[df["status"] == "ARCHIVE_CONSISTENT", "trade_date"]
        chosen += [(date.fromisoformat(d), "ARCHIVE_CONSISTENT") for d in archive][
            : n - len(chosen)
        ]
    return sorted(chosen)


def baseline_quality(days: list[tuple[date, str]]) -> str:
    """``pure`` — все дни окна ``FINAL``; ``mixed`` — есть архивные; ``empty`` — дней нет."""
    if not days:
        return "empty"
    return "pure" if all(status == "FINAL" for _, status in days) else "mixed"


# ---------------------------------------------------------------------- #
# Открытый интерес (SPEC-0007)
# ---------------------------------------------------------------------- #
OI_FLOW_COLUMNS = [
    "timestamp",
    "oi_close",
    "oi_change",
    "opened",
    "closed",
    "transferred",
    "outside",
    "trades",
]


def get_open_interest(
    repo: MarketDataRepository, start_time: datetime, end_time: datetime
) -> pd.DataFrame:
    """Ряд открытого интереса из стрима T-Invest (только фьючерсы): ``ts``, ``value``.

    Значение приходит при каждом изменении ОИ. ОИ Мосбиржи считает позиции
    обеих сторон. Минуты ``DEGRADED`` (SPEC-0004) — и для ОИ недостоверны.
    Хранится 7 дней; долгая история — :func:`get_oi_flow` по ленте ISS.
    """
    if start_time.tzinfo is None:
        start_time = start_time.replace(tzinfo=UTC)
    if end_time.tzinfo is None:
        end_time = end_time.replace(tzinfo=UTC)
    return repo.read_open_interest(start_time, end_time)


def get_contract(repo: MarketDataRepository, day: date) -> str | None:
    """Тикер активного контракта непрерывного фьючерса за день (SPEC-0014 G-1).

    Из решения ролла (``active_contract``); для дней до SPEC-0014 без решения —
    прежняя запись сверки ``meta['contract:D']``.
    """
    return decided_ticker(repo, day) or repo.get_meta(f"contract:{day.isoformat()}")


def get_oi_flow(
    iss_repo: IssTapeRepository,
    secid: str,
    start_time: datetime,
    end_time: datetime,
    timeframe: str = "1min",
) -> pd.DataFrame:
    """Поток открытого интереса по ленте ISS (задержка 15 минут), по барам ``timeframe``.

    Для каждой сделки контракта (в порядке заключения) ΔОИ — разница
    ``OPENPOSITION`` с предыдущей сделкой; ОИ Мосбиржи считает обе стороны,
    поэтому: ``opened`` = max(ΔОИ, 0)/2, ``closed`` = max(−ΔОИ, 0)/2 (в пределах
    количества), ``transferred`` = количество − |ΔОИ|/2, ``outside`` — изменение
    ОИ сделками вне анонимной ленты (|ΔОИ| > 2 × количество). Колонки:
    ``timestamp`` (начало бара, UTC), ``oi_close``, ``oi_change``, ``opened``,
    ``closed``, ``transferred``, ``outside``, ``trades``.
    """
    if start_time.tzinfo is None:
        start_time = start_time.replace(tzinfo=UTC)
    if end_time.tzinfo is None:
        end_time = end_time.replace(tzinfo=UTC)
    # Запас назад — чтобы знать ОИ до первой сделки окна.
    rows = iss_repo.read_oi_trades(secid, start_time - pd.Timedelta(hours=3), end_time)
    if not rows:
        return pd.DataFrame(columns=OI_FLOW_COLUMNS)
    df = pd.DataFrame(rows, columns=["timestamp", "quantity", "oi"])
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
    df["delta"] = df["oi"].diff()
    df = df[(df["timestamp"] >= start_time) & df["delta"].notna()].copy()
    if df.empty:
        return pd.DataFrame(columns=OI_FLOW_COLUMNS)
    half = (df["delta"].abs() / 2).clip(upper=df["quantity"])
    df["opened"] = np.where(df["delta"] > 0, half, 0.0)
    df["closed"] = np.where(df["delta"] < 0, half, 0.0)
    df["transferred"] = df["quantity"] - half
    df["outside"] = (df["delta"].abs() / 2 - df["quantity"]).clip(lower=0)
    bars = (
        df.groupby(pd.Grouper(key="timestamp", freq=timeframe))
        .agg(
            oi_close=("oi", "last"),
            oi_change=("delta", "sum"),
            opened=("opened", "sum"),
            closed=("closed", "sum"),
            transferred=("transferred", "sum"),
            outside=("outside", "sum"),
            trades=("quantity", "size"),
        )
        .reset_index()
    )
    bars = bars[bars["trades"] > 0].reset_index(drop=True)
    return bars[OI_FLOW_COLUMNS]


# ---------------------------------------------------------------------- #
# Сигналы (SPEC-0008)
# ---------------------------------------------------------------------- #
def _utc_iso(moment: datetime) -> str:
    moment = moment if moment.tzinfo else moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def get_signals(
    repo: SignalRepository, start: datetime, end: datetime, ticker: str | None = None
) -> pd.DataFrame:
    """Сигналы с концом окна в ``[start, end)``: статус ``PENDING`` / ``CONFIRMED`` /
    ``REVOKED`` / ``SUPPRESSED``, ``outcome`` / ``reason``, событие (``event_json``)."""
    return repo.read_signals(_utc_iso(start), _utc_iso(end), ticker)


def get_signal_stats(repo: SignalRepository, start: datetime, end: datetime) -> pd.DataFrame:
    """Режим наблюдения (SPEC-0001): по инструменту и типу — выдано, подтверждено,
    отозвано по причинам, отсеяно, доля отзывов и медианная задержка итога, мин."""
    df = repo.read_signals(_utc_iso(start), _utc_iso(end))
    columns = ["ticker", "event_type", "status", "reason", "count"]
    if df.empty:
        return pd.DataFrame(columns=[*columns, "revoked_share", "verify_delay_min"])
    df["reason"] = df["reason"].fillna("")
    counts = df.groupby(["ticker", "event_type", "status", "reason"]).size().reset_index()
    counts.columns = columns
    issued = df.loc[df["status"] != "SUPPRESSED"].groupby(["ticker", "event_type"]).size()
    revoked = df.loc[df["status"] == "REVOKED"].groupby(["ticker", "event_type"]).size()
    share = (revoked / issued).fillna(0.0).rename("revoked_share")
    resolved = df.loc[df["status"].isin(["CONFIRMED", "REVOKED"])]
    delay = (
        pd.to_datetime(resolved["resolved_at"], utc=True, format="ISO8601")
        - pd.to_datetime(resolved["window_to"], utc=True, format="ISO8601")
    ).dt.total_seconds() / 60.0
    delays = delay.groupby([resolved["ticker"], resolved["event_type"]]).median()
    out = counts.merge(share.reset_index(), on=["ticker", "event_type"], how="left")
    out = out.merge(
        delays.rename("verify_delay_min").reset_index(), on=["ticker", "event_type"], how="left"
    )
    return out


def query_signals(
    repo: SignalRepository,
    start: datetime,
    end: datetime,
    *,
    tickers: list[str] | None = None,
    types: list[str] | None = None,
    statuses: list[str] | None = None,
    secids: list[str] | None = None,
    before: tuple[str, str] | None = None,
    limit: int = 200,
) -> pd.DataFrame:
    """Сигналы с концом окна в ``[start, end)`` по фильтрам, новые сверху, страницей
    (SPEC-0016). ``before`` — ключ (``window_to``, ``signal_id``) конца прошлой страницы."""
    return repo.query_signals(
        _utc_iso(start),
        _utc_iso(end),
        tickers=tickers or (),
        types=types or (),
        statuses=statuses or (),
        secids=secids or (),
        before=before,
        limit=limit,
    )


def count_signals(
    repo: SignalRepository,
    start: datetime,
    end: datetime,
    *,
    tickers: list[str] | None = None,
    types: list[str] | None = None,
    statuses: list[str] | None = None,
    secids: list[str] | None = None,
) -> list[tuple[str, str | None, int]]:
    """Число сигналов окна по ``(статус, причина)`` с фильтрами :func:`query_signals`."""
    return repo.count_signals(
        _utc_iso(start),
        _utc_iso(end),
        tickers=tickers or (),
        types=types or (),
        statuses=statuses or (),
        secids=secids or (),
    )


# ---------------------------------------------------------------------- #
# Качество окна для UI (SPEC-0016 G-3)
# ---------------------------------------------------------------------- #
MINUTE = timedelta(minutes=1)


def parse_utc(value: object) -> datetime:
    """Время из хранилища или запроса → aware UTC."""
    moment: datetime = pd.Timestamp(str(value)).to_pydatetime()
    return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment.astimezone(UTC)


def minute_runs(minutes: list[tuple[datetime, tuple[str, ...]]]) -> list[dict[str, object]]:
    """Склеивает соседние минуты с одинаковыми причинами в отрезки ``{from, to, reasons}``
    (``to`` — конец последней минуты)."""
    runs: list[dict[str, object]] = []
    for minute, reasons in sorted(minutes):
        last = runs[-1] if runs else None
        if last is not None and last["to"] == minute and last["reasons"] == list(reasons):
            last["to"] = minute + MINUTE
        else:
            runs.append({"from": minute, "to": minute + MINUTE, "reasons": list(reasons)})
    return runs


def get_quality_intervals(
    repo: MarketDataRepository, start_time: datetime, end_time: datetime
) -> list[dict[str, object]]:
    """Интервалы состояния ``DEGRADED``, пересекающие ``[start_time, end_time)`` (SPEC-0004).

    Интервал — от перехода в ``DEGRADED`` до следующего перехода (``OK`` или
    ``DEGRADED`` с другими причинами); ``to = None`` — активен сейчас.
    Состояние на начало окна — по последнему переходу до него.
    """
    events = [
        (parse_utc(ts), state, [r for r in reasons.split(",") if r])
        for ts, state, reasons in repo.quality_events_between(start_time, end_time)
    ]
    start, end = parse_utc(start_time.isoformat()), parse_utc(end_time.isoformat())
    intervals: list[dict[str, object]] = []
    for idx, (moment, state, reasons) in enumerate(events):
        if state != "DEGRADED":
            continue
        until = events[idx + 1][0] if idx + 1 < len(events) else None
        if moment >= end or (until is not None and until <= start):
            continue
        intervals.append({"from": moment, "to": until, "reasons": reasons})
    return intervals


def get_marked_runs(
    repo: MarketDataRepository, start_time: datetime, end_time: datetime
) -> list[dict[str, object]]:
    """Минуты ``DEGRADED`` окна (SPEC-0004), склеенные в отрезки по причинам."""
    df = get_degraded_minutes(repo, start_time, end_time)
    return minute_runs(
        [
            (m.to_pydatetime(), tuple(sorted(set(str(r).split(",")))))
            for m, r in zip(df["minute"], df["reasons"], strict=True)
        ]
    )


def get_verdict_runs(
    repo: MarketDataRepository, start_time: datetime, end_time: datetime
) -> dict[str, object]:
    """Отрезки минут ``GAP`` и ``REPAIRED`` окна и ``verified_until`` (SPEC-0005)."""
    df = get_minute_verdicts(repo, start_time, end_time)
    out: dict[str, object] = {"verified_until": get_verified_until(repo)}
    for status, key in (("GAP", "gap"), ("REPAIRED", "repaired")):
        rows: list[object] = [] if df.empty else list(df.loc[df["status"] == status, "minute"])
        runs = minute_runs([(parse_utc(m), ()) for m in rows])
        out[key] = [{"from": r["from"], "to": r["to"]} for r in runs]
    return out


def get_window_quality(
    repo: MarketDataRepository, start_time: datetime, end_time: datetime, days: set[str]
) -> dict[str, object]:
    """Качество окна данных для свечей и footprint (SPEC-0016 G-3).

    ``days`` — дни UTC окна со сделками. Для каждого: источник (``parquet`` /
    ``sqlite``, как в :func:`load_ticks`) и вердикт дня SPEC-0006 (``None`` —
    не проверен; дни выходных входят в торговый день понедельника и своего
    вердикта не имеют). Плюс отрезки ``DEGRADED`` / ``GAP`` / ``REPAIRED`` и
    ``verified_until``.
    """
    cold = repo.parquet_days_available()
    verdicts = repo.day_verdicts()
    status = dict(zip(verdicts["trade_date"], verdicts["status"], strict=True))
    return {
        "days": [
            {
                "day": day,
                "source": "parquet" if day in cold else "sqlite",
                "verdict": status.get(day),
            }
            for day in sorted(days)
        ],
        "marked": get_marked_runs(repo, start_time, end_time),
        **get_verdict_runs(repo, start_time, end_time),
    }


# ---------------------------------------------------------------------- #
# Кластерные бары (SPEC-0017)
# ---------------------------------------------------------------------- #
def secid_of(instrument: Instrument, repo: MarketDataRepository, day: str) -> str | None:
    """Тикер биржи за UTC-день: у непрерывного фьючерса — решение ролла (SPEC-0014)."""
    if not instrument.is_continuous:
        return instrument.id
    return get_contract(repo, date.fromisoformat(day))


def get_cluster_bars(
    config: AppConfig,
    repo: MarketDataRepository,
    ticker: str,
    start_time: datetime,
    end_time: datetime,
    timeframe: str,
    now: datetime,
    *,
    closed_by: datetime | None = None,
) -> list[dict[str, object]]:
    """Закрытые кластерные бары с ``open_time`` в ``[start_time, end_time)`` (SPEC-0017).

    Тики — :func:`load_ticks` (как у :func:`get_candles`, G-5); классификация —
    :func:`cluster_bars.classify` (G-1); бар закрыт, когда ``open_time + tf ≤
    closed_by``, по умолчанию ``closed_by = now − batch.flush_interval_sec`` (G-4;
    поток SPEC-0018 передаёт водяной знак записи коллектора). Записи — поля
    контракта бара (``ClusterBar`` без ``_links``), ``open_time`` — aware UTC, по
    возрастанию.
    """
    return get_cluster_bars_multi(
        config, repo, ticker, {timeframe: (start_time, end_time)}, now, closed_by=closed_by
    )[timeframe]


def get_cluster_bars_multi(
    config: AppConfig,
    repo: MarketDataRepository,
    ticker: str,
    windows: Mapping[str, tuple[datetime, datetime]],
    now: datetime,
    *,
    closed_by: datetime | None = None,
) -> dict[str, list[dict[str, object]]]:
    """Бары нескольких таймфреймов ``{tf: [start, end)}`` из одного чтения тиков.

    Тот же результат, что :func:`get_cluster_bars` по каждому таймфрейму
    (SPEC-0017 G-1); поток SPEC-0018 строит так все таймфреймы, закрывшиеся на
    одной границе, за одно чтение хранилища.
    """
    out: dict[str, list[dict[str, object]]] = {tf: [] for tf in windows}
    if not windows:
        return out
    instrument = _instrument_of(config, repo, ticker)
    tick_size = float(instrument.tick_size)
    bars_cfg = config.bars
    step = bars_cfg.step_of(instrument)  # SPEC-0019 G-2: шаг актива у хранилища контракта
    params = bars_cfg.params
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    # SPEC-0017 G-4: только закрытые бары; последние сделки коллектор пишет пакетом.
    limit = (
        now - timedelta(seconds=config.batch.flush_interval_sec)
        if closed_by is None
        else parse_utc(closed_by.isoformat())
    )
    bounds: dict[str, tuple[datetime, datetime, timedelta]] = {}
    for tf, (start_time, end_time) in windows.items():
        start = parse_utc(start_time.isoformat())
        end = parse_utc(end_time.isoformat())
        span = timedelta(minutes=cb.TF_MINUTES[tf])
        if start < end:
            bounds[tf] = (start, end, span)
    if not bounds:
        return out
    read_from = min(epoch + ((s - epoch) // span) * span for s, _e, span in bounds.values())
    read_to = max(epoch + -((epoch - e) // span) * span for _s, e, span in bounds.values())
    ticks = load_ticks(repo, read_from, read_to, ticker)
    if not ticks.empty:  # время разбирается один раз на все таймфреймы
        ticks = ticks.assign(timestamp=pd.to_datetime(ticks["timestamp"], utc=True))

    raw: dict[str, list[cb.RawBar]] = {}
    for tf, (start, end, span) in bounds.items():
        raw[tf] = [
            bar
            for bar in cb.build_footprints(ticks, tf, tick_size, step)
            if start <= bar.open_time < end and bar.open_time + span <= limit
        ]
    built = [(tf, bar) for tf, bars in raw.items() for bar in bars]
    if not built:
        return out

    first = min(bar.open_time for _tf, bar in built)
    last = max(bar.open_time + bounds[tf][2] for tf, bar in built)
    marks: dict[datetime, list[str]] = {}
    degraded = get_degraded_minutes(repo, first, last)
    for minute, reasons in zip(degraded["minute"], degraded["reasons"], strict=True):
        marks[parse_utc(minute)] = [r for r in str(reasons).split(",") if r]
    verdicts = get_minute_verdicts(repo, first, last)
    gaps = (
        set()
        if verdicts.empty
        else {parse_utc(m) for m in verdicts.loc[verdicts["status"] == "GAP", "minute"]}
    )
    days = repo.day_verdicts()
    final_days = set(days.loc[days["status"] == "FINAL", "trade_date"]) if not days.empty else set()
    verified = get_verified_until(repo)
    verified = None if verified is None else parse_utc(verified.isoformat())
    # SPEC-0017 G-6: версия правил и шаг уровней — в каждом баре.
    level_step = round(step * tick_size, 10)
    secids: dict[str, str | None] = {}
    uids = repo.uids()  # SPEC-0018 G-8: только сохранённое соответствие, без сети

    for tf, bars in raw.items():
        for bar in bars:
            day = bar.open_time.strftime("%Y-%m-%d")
            if day not in secids:
                secids[day] = secid_of(instrument, repo, day)
            secid = secids[day]
            q = cb.bar_quality(bar.open_time, tf, marks, gaps, final_days, verified)
            # SPEC-0017 G-1, G-3: одна функция классификации; неполные минуты — NONE.
            c = cb.classify(bar.footprint, params, quality_ok=q.quality == cb.QUALITY_OK)
            out[tf].append(
                {
                    "instrument": ticker,
                    "secid": secid,
                    "uid": None if secid is None else uids.get(secid),
                    "timeframe": tf,
                    "open_time": bar.open_time,
                    "revision": q.revision,
                    "quality": q.quality,
                    "quality_reasons": q.reasons,
                    "classifier_version": bars_cfg.classifier_version,
                    "open": bar.open,
                    "high": bar.high,
                    "low": bar.low,
                    "close": bar.close,
                    "volume": bar.volume,
                    "delta": bar.delta,
                    "level_step": level_step,
                    "poc_price": None if c.poc_k is None else round(c.poc_k * level_step, 10),
                    "poc_body_pos": c.poc_body_pos,
                    "poc_bar_pos": c.poc_bar_pos,
                    "label": c.label,
                    "kind": c.kind,
                    "direction": c.direction,
                    "grade": c.grade,
                    "none_reason": c.none_reason,
                    "gap_levels": c.gap_levels,
                    "super": c.super,
                    "delta_effect": c.delta_effect,
                    "delta_peak_pos": c.delta_peak_pos,
                }
            )
    return out
