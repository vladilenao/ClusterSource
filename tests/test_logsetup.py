"""SPEC-0015: суточная ротация лога с gzip и перенос старого лога."""

from __future__ import annotations

import gzip
import logging
import time
from datetime import date
from pathlib import Path

import pytest

from cluster_source.config import AppConfig, LogConfig
from cluster_source.logsetup import LOG_NAME, make_file_handler, split_log


def _emit(handler: logging.Handler, message: str) -> None:
    handler.emit(logging.LogRecord("t", logging.INFO, __file__, 1, message, None, None))


def _force_rollover(handler: logging.handlers.TimedRotatingFileHandler) -> None:
    handler.rolloverAt = int(time.time()) - 1


def test_rollover_gzips_previous_day(tmp_path: Path) -> None:
    """SPEC-0015 G-1 (A-1): прошедший день — в .YYYY-MM-DD.gz, текущий — в cluster_source.log."""
    handler = make_file_handler(LogConfig(dir=tmp_path / "logs", retention_days=3))
    try:
        _emit(handler, "строка вчера")
        _force_rollover(handler)
        _emit(handler, "строка сегодня")
    finally:
        handler.close()
    logs = tmp_path / "logs"
    rotated = sorted(p.name for p in logs.glob(f"{LOG_NAME}.*"))
    assert len(rotated) == 1
    assert rotated[0].endswith(".gz")
    day = rotated[0].removeprefix(f"{LOG_NAME}.").removesuffix(".gz")
    date.fromisoformat(day)  # имя — дата дня
    assert gzip.decompress((logs / rotated[0]).read_bytes()).decode() == "строка вчера\n"
    assert (logs / LOG_NAME).read_text(encoding="utf-8") == "строка сегодня\n"
    assert not list(logs.glob("*.tmp"))


def test_retention_keeps_newest_days(tmp_path: Path) -> None:
    """SPEC-0015 G-2 (A-2): файлов прошедших дней не больше retention_days, удаляются старые."""
    logs = tmp_path / "logs"
    logs.mkdir()
    for day in ("2026-09-01", "2026-09-02", "2026-09-03", "2026-09-04"):
        (logs / f"{LOG_NAME}.{day}.gz").write_bytes(gzip.compress(day.encode()))
    (logs / "other.txt").write_text("не трогать", encoding="utf-8")
    handler = make_file_handler(LogConfig(dir=logs, retention_days=3))
    try:
        _emit(handler, "a")
        _force_rollover(handler)
        _emit(handler, "b")
    finally:
        handler.close()
    rotated = sorted(p.name for p in logs.glob(f"{LOG_NAME}.*.gz"))
    assert len(rotated) == 3
    assert f"{LOG_NAME}.2026-09-01.gz" not in rotated
    assert f"{LOG_NAME}.2026-09-02.gz" not in rotated
    assert f"{LOG_NAME}.2026-09-04.gz" in rotated
    assert (logs / "other.txt").exists()


LEGACY = (
    "2026-09-05 18:39:16,376 [INFO] a: старт\n"
    "2026-09-05 23:59:59,999 [ERROR] a: сбой\n"
    "Traceback (most recent call last):\n"
    '  File "x.py", line 1\n'
    "2026-09-06 00:00:00,001 [INFO] a: новый день\n"
    "2026-11-17 09:52:16,000 [INFO] a: сегодня\n"
    "  продолжение без времени\n"
)


def test_split_legacy_log_by_day(tmp_path: Path) -> None:
    """SPEC-0015 G-3 (A-3): строки по дням, трассировки — к дню предыдущей строки,
    сегодняшний день — в начало текущего файла, ничего не потеряно, исходник цел."""
    source = tmp_path / LOG_NAME
    source.write_text(LEGACY, encoding="utf-8")
    logs = tmp_path / "logs"
    logs.mkdir()
    (logs / LOG_NAME).write_text("2026-11-17 10:00:00,000 [INFO] a: уже после запуска\n")

    counts = split_log(source, logs, today=date(2026, 11, 17))

    assert counts == {"2026-09-05": 4, "2026-09-06": 1, "2026-11-17": 2}
    day1 = gzip.decompress((logs / f"{LOG_NAME}.2026-09-05.gz").read_bytes()).decode()
    assert day1 == "".join(LEGACY.splitlines(keepends=True)[:4])
    day2 = gzip.decompress((logs / f"{LOG_NAME}.2026-09-06.gz").read_bytes()).decode()
    assert day2 == "2026-09-06 00:00:00,001 [INFO] a: новый день\n"
    assert (logs / LOG_NAME).read_text(encoding="utf-8") == (
        "2026-11-17 09:52:16,000 [INFO] a: сегодня\n"
        "  продолжение без времени\n"
        "2026-11-17 10:00:00,000 [INFO] a: уже после запуска\n"
    )
    assert source.read_text(encoding="utf-8") == LEGACY
    assert sum(counts.values()) == len(LEGACY.splitlines())
    assert not list(logs.glob("*.tmp"))


def test_split_refuses_to_overwrite(tmp_path: Path) -> None:
    """SPEC-0015 G-3 (A-4): файл дня уже есть — отказ, ничего не записано."""
    source = tmp_path / LOG_NAME
    source.write_text(LEGACY, encoding="utf-8")
    logs = tmp_path / "logs"
    logs.mkdir()
    existing = logs / f"{LOG_NAME}.2026-09-06.gz"
    existing.write_bytes(gzip.compress(b"old"))

    with pytest.raises(FileExistsError):
        split_log(source, logs, today=date(2026, 11, 17))

    assert sorted(p.name for p in logs.iterdir()) == [existing.name]
    assert gzip.decompress(existing.read_bytes()) == b"old"


def test_log_config_parsed_from_yaml(tmp_path: Path) -> None:
    """SPEC-0015: блок log из YAML; по умолчанию logs/ и 180 дней; retention_days ≥ 1."""
    path = tmp_path / "config.yaml"
    path.write_text("TOKEN: t\ndata_dir: d\n", encoding="utf-8")
    assert AppConfig.from_yaml(path).log == LogConfig(dir=Path("logs"), retention_days=180)
    path.write_text("TOKEN: t\ndata_dir: d\nlog:\n  dir: /var/x\n  retention_days: 30\n")
    assert AppConfig.from_yaml(path).log == LogConfig(dir=Path("/var/x"), retention_days=30)
    path.write_text("TOKEN: t\ndata_dir: d\nlog:\n  retention_days: 0\n")
    with pytest.raises(ValueError):
        AppConfig.from_yaml(path)
