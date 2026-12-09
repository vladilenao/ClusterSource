"""SPEC-0017: кластерные бары — классификатор bars-v1 на синтетических footprint."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest
from conftest import make_config

from cluster_source import cluster_bars as cb
from cluster_source import reader
from cluster_source.cluster_bars import BarParams, Footprint, classify
from cluster_source.config import AppConfig, BarsConfig, Instrument, InstrumentType
from cluster_source.database import MarketDataRepository

UTC = UTC
P = BarParams()
SBER = Instrument(id="SBER", type=InstrumentType.SHARE, tick_size=0.01, lot_size=10)
#: Вторник 13.10.2026, 10:00 МСК.
T = datetime(2026, 10, 13, 7, 0, tzinfo=UTC)


def fp(
    open_k: int,
    close_k: int,
    poc: list[int],
    *,
    low: int = 5,
    high: int = 25,
    delta: dict[int, float] | None = None,
) -> Footprint:
    """Footprint: на каждом уровне Low…High по 1 лоту с каждой стороны, на ``poc`` — 100;
    ``delta`` — добавить покупки (> 0) или продажи (< 0) на уровне."""
    levels: dict[int, tuple[float, float]] = {}
    for k in range(low, high + 1):
        size = 50.0 if k in poc else 1.0
        levels[k] = (size, size)
    for k, d in (delta or {}).items():
        b, s = levels[k]
        levels[k] = (b + max(d, 0.0), s + max(-d, 0.0))
    return Footprint(open_k=open_k, high_k=high, low_k=low, close_k=close_k, levels=levels)


# --------------------------------------------------------------------------- #
# Метки (G-2)
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("poc", "label", "gap"),
    [(7, "DU1", 2), (10, "DU2", None), (12, "DU3", None), (18, "SU3", None),
     (20, "SU2", None), (22, "SU1", 1)],
)  # fmt: skip
def test_bull_labels(poc: int, label: str, gap: int | None) -> None:
    """SPEC-0017 G-2 (A-1): бычий бар Open 10 → Close 20, все шесть меток по месту POC."""
    c = classify(fp(10, 20, [poc]), P)
    assert (c.label, c.kind, c.direction, c.grade) == (label, label[0], "U", int(label[2]))
    assert c.none_reason is None and c.gap_levels == gap
    assert c.poc_k == poc and c.poc_body_pos == round((poc - 10) / 10, 4)
    assert c.poc_bar_pos == round((poc - 5) / 20, 4)


@pytest.mark.parametrize(
    ("poc", "label", "gap"),
    [(22, "DD1", 1), (20, "DD2", None), (18, "DD3", None), (12, "SD3", None),
     (10, "SD2", None), (7, "SD1", 2)],
)  # fmt: skip
def test_bear_labels(poc: int, label: str, gap: int | None) -> None:
    """SPEC-0017 G-2 (A-1): медвежий бар Open 20 → Close 10, все шесть меток."""
    c = classify(fp(20, 10, [poc]), P)
    assert (c.label, c.kind, c.direction, c.grade) == (label, label[0], "D", int(label[2]))
    assert c.gap_levels == gap
    assert c.poc_body_pos == round((poc - 10) / 10, 4)  # 0 — низ тела (Close)


def test_doji() -> None:
    """SPEC-0017 G-2 (A-2): тело меньше min_body_levels — NONE (doji), poc_body_pos null."""
    c = classify(fp(15, 15, [12]), P)
    assert (c.label, c.none_reason, c.kind, c.grade) == ("NONE", "doji", None, None)
    assert c.poc_body_pos is None and c.poc_k == 12 and c.poc_bar_pos == 0.35
    assert not c.super and c.delta_effect is None
    wide = classify(fp(10, 12, [7]), replace(P, min_body_levels=3))
    assert (wide.label, wide.none_reason) == ("NONE", "doji")
    assert classify(fp(10, 13, [7]), replace(P, min_body_levels=3)).label == "DU1"
    # Доджи с ничьей POC: ближайший к телу, при равенстве — нижний; причина — doji.
    tie = classify(fp(15, 15, [13, 17]), P)
    assert (tie.none_reason, tie.poc_k) == ("doji", 13)


def test_poc_middle() -> None:
    """SPEC-0017 G-2 (A-2): POC ровно посередине тела — NONE (poc_middle); нечётное тело
    середины на уровне не имеет."""
    for open_k, close_k in ((10, 20), (20, 10)):
        c = classify(fp(open_k, close_k, [15]), P)
        assert (c.label, c.none_reason, c.poc_body_pos) == ("NONE", "poc_middle", 0.5)
    assert classify(fp(10, 21, [15]), P).label == "DU3"
    assert classify(fp(10, 21, [16]), P).label == "SU3"


def test_no_levels() -> None:
    """SPEC-0017 G-2 (A-2): у бара только сделки без стороны — POC нет, NONE (no_levels)."""
    c = classify(Footprint(open_k=10, high_k=12, low_k=9, close_k=12, levels={}), P)
    assert (c.label, c.none_reason, c.poc_k, c.poc_body_pos, c.poc_bar_pos) == (
        "NONE", "no_levels", None, None, None)  # fmt: skip
    assert c.delta_peak_pos is None


def test_gap_and_super() -> None:
    """SPEC-0017 G-2 (A-3): дырка — уровни строго между POC и краем тела; вплотную —
    сила 1 без супер; дырка ≥ super_min_gap_levels — супер; у силы 2/3 дырки нет."""
    adjacent = classify(fp(10, 20, [9]), P)
    assert (adjacent.label, adjacent.gap_levels, adjacent.super) == ("DU1", 0, False)
    one = classify(fp(10, 20, [8]), P)
    assert (one.gap_levels, one.super) == (1, True)
    assert not classify(fp(10, 20, [8]), replace(P, super_min_gap_levels=2)).super
    assert classify(fp(10, 20, [8]), replace(P, super_min_gap_levels=0)).super
    assert classify(fp(10, 20, [9]), replace(P, super_min_gap_levels=0)).super
    far = classify(fp(20, 10, [4], low=0), P)  # SD1, Close 10, POC 4: уровни 5…9
    assert (far.label, far.gap_levels, far.super) == ("SD1", 5, True)
    for poc in (10, 12, 18, 20):
        c = classify(fp(10, 20, [poc]), P)
        assert c.gap_levels is None and not c.super


def test_poc_tie() -> None:
    """SPEC-0017 G-2 (A-4): ничья POC — ближе к телу, затем к середине тела;
    симметричная ничья — NONE (poc_tie), в poc_k — нижний кандидат."""
    assert classify(fp(10, 20, [7, 12]), P).label == "DU3"  # тело важнее хвоста
    assert classify(fp(10, 20, [8, 23]), P).label == "DU1"  # 2 уровня до тела против 3
    assert classify(fp(10, 20, [10, 22]), P).label == "DU2"  # край тела — расстояние 0
    assert classify(fp(10, 20, [13, 18]), P).label == "DU3"  # ближе к середине (15)
    sym = classify(fp(10, 20, [12, 18]), P)
    assert (sym.label, sym.none_reason, sym.poc_k) == ("NONE", "poc_tie", 12)
    tails = classify(fp(10, 20, [8, 22]), P)
    assert (tails.label, tails.none_reason) == ("NONE", "poc_tie")


# --------------------------------------------------------------------------- #
# Дельта
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    ("open_k", "close_k", "poc", "delta", "label", "effect"),
    [
        (10, 20, 7, 30.0, "DU1", "strengthens"),
        (10, 20, 7, -30.0, "DU1", "weakens"),
        (10, 20, 22, 30.0, "SU1", "weakens"),
        (10, 20, 22, -30.0, "SU1", "strengthens"),
        (20, 10, 22, -30.0, "DD1", "strengthens"),
        (20, 10, 22, 30.0, "DD1", "weakens"),
        (20, 10, 7, -30.0, "SD1", "weakens"),
        (20, 10, 7, 30.0, "SD1", "strengthens"),
        (10, 20, 12, 30.0, "DU3", "strengthens"),
        (20, 10, 10, 30.0, "SD2", "strengthens"),
    ],
)  # fmt: skip
def test_delta_effect(
    open_k: int, close_k: int, poc: int, delta: float, label: str, effect: str
) -> None:
    """SPEC-0017 (A-5): дельта по направлению бара усиливает D и ослабляет S, против —
    наоборот; для бычьих и медвежьих баров."""
    c = classify(fp(open_k, close_k, [poc], delta={15: delta}), P)
    assert (c.label, c.delta_effect) == (label, effect)


def test_delta_effect_zero_and_none() -> None:
    """SPEC-0017 (A-5): дельта 0 — эффекта нет; у NONE — тоже."""
    assert classify(fp(10, 20, [7]), P).delta_effect is None
    assert classify(fp(10, 20, [15], delta={6: 5.0}), P).delta_effect is None  # NONE


def test_delta_peak_pos() -> None:
    """SPEC-0017 (A-5): место дельты — уровень с наибольшей по модулю дельтой знака дельты
    бара (0 — Low, 1 — High); ничья — ближе к середине бара, затем нижний."""
    up = classify(fp(10, 20, [7], delta={23: 9.0, 6: -4.0}), P)
    assert up.delta_peak_pos == 0.9  # (23 − 5) / 20
    down = classify(fp(20, 10, [22], delta={7: -9.0, 24: 4.0}), P)
    assert down.delta_peak_pos == 0.1
    tie = classify(fp(10, 20, [7], delta={6: 5.0, 24: 5.0}), P)
    assert tie.delta_peak_pos == 0.05  # равны и равноудалены от середины — нижний
    near = classify(fp(10, 20, [7], delta={8: 5.0, 20: 5.0}), P)
    assert near.delta_peak_pos == 0.75  # 20 ближе к середине 15, чем 8
    assert classify(fp(10, 20, [7]), P).delta_peak_pos is None  # дельта 0
    flat = Footprint(open_k=5, high_k=5, low_k=5, close_k=5, levels={5: (3.0, 1.0)})
    assert classify(flat, P).delta_peak_pos is None  # High = Low


def test_classify_is_pure() -> None:
    """SPEC-0017 G-1: одинаковый вход — одинаковый результат, вход не меняется."""
    footprint = fp(10, 20, [7, 12], delta={23: 9.0})
    before = dict(footprint.levels)
    assert classify(footprint, P) == classify(footprint, P)
    assert dict(footprint.levels) == before


# --------------------------------------------------------------------------- #
# Бары из тиков, шаг уровней, качество (G-3, G-4, G-5)
# --------------------------------------------------------------------------- #
def ticks(rows: list[tuple[datetime, float, int, str]]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"timestamp": ts, "price": p, "volume": v, "direction": d, "ticker": "X",
             "trade_id": f"s{ts.timestamp()}_{p}_{v}_{i}"}
            for i, (ts, p, v, d) in enumerate(rows)
        ]
    )  # fmt: skip


def test_level_step() -> None:
    """SPEC-0017 (A-6): шаг уровней > 1 тика — уровни floor(тик / шаг), тело и метка по
    укрупнённым уровням; OHLC — в ценах по шагу инструмента."""
    s = timedelta(seconds=1)
    df = ticks([(T, 100, 1, "BUY"), (T + s, 104, 1, "SELL"), (T + 2 * s, 112, 30, "BUY"),
                (T + 3 * s, 113, 30, "SELL"), (T + 4 * s, 109, 2, "BUY")])  # fmt: skip
    (bar,) = cb.build_footprints(df, "5m", 1.0, 5)
    assert (bar.open, bar.high, bar.low, bar.close, bar.volume, bar.delta) == (
        100.0, 113.0, 100.0, 109.0, 64, 2)  # fmt: skip
    f = bar.footprint
    assert (f.open_k, f.close_k, f.low_k, f.high_k) == (20, 21, 20, 22)
    assert f.levels == {20: (1.0, 1.0), 21: (2.0, 0.0), 22: (30.0, 30.0)}
    c = classify(f, P)
    assert (c.label, c.gap_levels, c.poc_k) == ("SU1", 0, 22)
    (fine,) = cb.build_footprints(df, "5m", 1.0, 1)
    c1 = classify(fine.footprint, P)
    assert (c1.label, c1.gap_levels) == ("SU1", 2)  # POC 112 или 113 → ближе к телу: 112


def test_build_grid_utc_epoch() -> None:
    """SPEC-0017 G-4: начало бара — UTC вниз до таймфрейма от эпохи; бары без сделок не
    возвращаются."""
    df = ticks([(T + timedelta(minutes=4, seconds=59), 300.0, 1, "BUY"),
                (T + timedelta(minutes=5), 300.1, 1, "SELL"),
                (T + timedelta(minutes=17), 300.2, 1, "BUY")])  # fmt: skip
    assert [b.open_time for b in cb.build_footprints(df, "5m", 0.01, 1)] == [
        T, T + timedelta(minutes=5), T + timedelta(minutes=15)]  # fmt: skip
    assert [b.open_time for b in cb.build_footprints(df, "1h", 0.01, 1)] == [T]
    assert cb.build_footprints(df.iloc[0:0], "5m", 0.01, 1) == []


def test_bar_quality_rules() -> None:
    """SPEC-0017 G-3 (A-7, A-8): отметки SPEC-0004 → degraded, GAP → gap (важнее);
    день FINAL — ok и final; ревизия final по verified_until."""
    m2 = T + timedelta(minutes=2)
    marks = {m2: ["stream_gap"], T + timedelta(minutes=7): ["latency"]}
    q = cb.bar_quality(T, "5m", marks, set(), set(), None)
    assert (q.quality, q.reasons, q.revision) == ("degraded", ["stream_gap"], "preliminary")
    q = cb.bar_quality(T, "5m", marks, {T + timedelta(minutes=4)}, set(), None)
    assert (q.quality, q.reasons) == ("gap", ["gap", "stream_gap"])
    clean = cb.bar_quality(T + timedelta(minutes=10), "5m", marks, set(), set(), None)
    assert (clean.quality, clean.reasons) == ("ok", [])
    final = cb.bar_quality(T, "5m", marks, {T}, {"2026-10-13"}, None)
    assert (final.quality, final.reasons, final.revision) == ("ok", [], "final")
    edge = T + timedelta(minutes=5)
    assert cb.bar_quality(T, "5m", {}, set(), set(), edge).revision == "final"
    assert cb.bar_quality(T, "5m", {}, set(), set(), edge - timedelta(seconds=1)).revision == (
        "preliminary")  # fmt: skip


# --------------------------------------------------------------------------- #
# Чтение из хранилища (reader.get_cluster_bars)
# --------------------------------------------------------------------------- #
@pytest.fixture
def cfg(tmp_path: Path) -> AppConfig:
    return replace(make_config(tmp_path, [SBER]), bars=BarsConfig(timeframes=("1m", "5m")))


def seed(repo: MarketDataRepository, start: datetime) -> list[tuple[datetime, float, int, str]]:
    """Бычий DU1-бар 5m и следующий за ним бар; сделка без стороны — в объёме."""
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
    repo.insert_ticks(ticks(rows).assign(ticker="SBER").to_dict("records"))
    return rows


def test_bars_match_candles(cfg: AppConfig) -> None:
    """SPEC-0017 G-4, G-5, G-6 (A-9): OHLCV и дельта бара равны свече /candles того же окна;
    метка, POC и дырка по уровням; secid и версия в каждом баре."""
    repo = MarketDataRepository(cfg.storage_root, SBER)
    seed(repo, T)
    now = T + timedelta(hours=1)
    bars = reader.get_cluster_bars(cfg, repo, "SBER", T, T + timedelta(minutes=10), "5m", now)
    candles = reader.get_candles(cfg, repo, "SBER", T, T + timedelta(minutes=10), "5m")
    assert [b["open_time"] for b in bars] == [t.to_pydatetime() for t in candles["timestamp"]]
    fields = ["open", "high", "low", "close", "volume", "delta"]
    for bar, (_, c) in zip(bars, candles.iterrows(), strict=True):
        assert [bar[f] for f in fields] == [c[f] for f in fields]
    first = bars[0]
    assert (first["label"], first["poc_price"], first["gap_levels"], first["super"]) == (
        "DU1", 300.0, 4, True)  # fmt: skip
    assert first["volume"] == 78 and first["delta"] == -5  # 3 лота без стороны — в объёме
    assert first["delta_effect"] == "weakens"
    assert (first["secid"], first["classifier_version"], first["level_step"]) == (
        "SBER", "bars-v1", 0.01)  # fmt: skip
    assert (first["quality"], first["revision"]) == ("ok", "preliminary")
    assert bars[1]["label"] == "SD2"  # Open 300.20 → Close 300.15, POC на Close


def test_open_bar_excluded(cfg: AppConfig) -> None:
    """SPEC-0017 G-4 (A-9): бар выдаётся только закрытым — конец + flush_interval_sec ≤ сейчас."""
    repo = MarketDataRepository(cfg.storage_root, SBER)
    seed(repo, T)
    end = T + timedelta(minutes=10)
    edge = T + timedelta(minutes=10, seconds=cfg.batch.flush_interval_sec)
    assert len(reader.get_cluster_bars(cfg, repo, "SBER", T, end, "5m", edge)) == 2
    early = edge - timedelta(seconds=1)
    assert [b["open_time"] for b in reader.get_cluster_bars(cfg, repo, "SBER", T, end, "5m",
                                                            early)] == [T]  # fmt: skip
    # Окно по open_time: from не по сетке — бар, начавшийся раньше, не входит.
    later = reader.get_cluster_bars(cfg, repo, "SBER", T + timedelta(minutes=1), end, "5m", edge)
    assert [b["open_time"] for b in later] == [T + timedelta(minutes=5)]


def test_quality_marks(cfg: AppConfig) -> None:
    """SPEC-0017 G-3 (A-7): минута со сбоем — degraded и NONE (quality), измеренные поля
    остаются; минута GAP — gap."""
    repo = MarketDataRepository(cfg.storage_root, SBER)
    seed(repo, T)
    repo.save_quality([((T + timedelta(minutes=2)).isoformat(), "stream_gap")], [])
    repo.save_minute_verdicts([((T + timedelta(minutes=6)).isoformat(), "GAP", 1, 0, 0, "")])
    now = T + timedelta(hours=1)
    first, second = reader.get_cluster_bars(cfg, repo, "SBER", T, T + timedelta(minutes=10),
                                            "5m", now)  # fmt: skip
    assert (first["quality"], first["quality_reasons"], first["label"], first["none_reason"]) == (
        "degraded", ["stream_gap"], "NONE", "quality")  # fmt: skip
    assert (first["kind"], first["direction"], first["grade"], first["gap_levels"]) == (
        None, None, None, None)  # fmt: skip
    assert first["super"] is False and first["delta_effect"] is None
    assert first["poc_price"] == 300.0 and first["volume"] == 78  # измерение остаётся
    assert (second["quality"], second["quality_reasons"], second["label"]) == (
        "gap", ["gap"], "NONE")  # fmt: skip


def test_quality_final_day(cfg: AppConfig) -> None:
    """SPEC-0017 G-3 (A-7, A-8): день FINAL — quality ok и revision final несмотря на
    отметки живого сбора; иначе final — по verified_until."""
    repo = MarketDataRepository(cfg.storage_root, SBER)
    seed(repo, T)
    repo.save_quality([((T + timedelta(minutes=2)).isoformat(), "stream_gap")], [])
    repo.set_meta("recon_verified_until", (T + timedelta(minutes=5)).isoformat())
    now = T + timedelta(hours=1)
    end = T + timedelta(minutes=10)
    first, second = reader.get_cluster_bars(cfg, repo, "SBER", T, end, "5m", now)
    assert (first["revision"], second["revision"]) == ("final", "preliminary")
    repo.set_day_verdict("2026-10-13", "FINAL", (8, 88.0), (8, 88.0), "iss_totals", "")
    first, second = reader.get_cluster_bars(cfg, repo, "SBER", T, end, "5m", now)
    assert (first["quality"], first["label"], first["revision"]) == ("ok", "DU1", "final")
    assert second["revision"] == "final"


def test_same_bars_hot_and_cold(tmp_path: Path) -> None:
    """SPEC-0017 G-1 (A-10): один день из SQLite и из Parquet даёт одинаковые бары."""
    hot_cfg = replace(make_config(tmp_path / "hot", [SBER]), bars=BarsConfig(timeframes=("5m",)))
    cold_cfg = replace(make_config(tmp_path / "cold", [SBER]), bars=BarsConfig(timeframes=("5m",)))
    hot = MarketDataRepository(hot_cfg.storage_root, SBER)
    cold = MarketDataRepository(cold_cfg.storage_root, SBER)
    rows = seed(hot, T)
    cold.write_parquet("2026-10-13", ticks(rows).assign(ticker="SBER"))
    end, now = T + timedelta(minutes=10), T + timedelta(days=1)
    from_hot = reader.get_cluster_bars(hot_cfg, hot, "SBER", T, end, "5m", now)
    from_cold = reader.get_cluster_bars(cold_cfg, cold, "SBER", T, end, "5m", now)
    assert from_hot == from_cold and len(from_hot) == 2
