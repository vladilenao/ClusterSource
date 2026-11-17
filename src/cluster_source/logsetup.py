"""Лог процесса: суточная ротация с gzip и разовый перенос старого лога (SPEC-0015).

Текущий день пишется в ``{log.dir}/cluster_source.log``; в полночь местного
времени (время в строках лога — местное) прошедший день уходит в
``cluster_source.log.YYYY-MM-DD.gz``. Хранится ``log.retention_days`` таких файлов.

Разовый перенос старого ``./cluster_source.log`` (процесс остановлен)::

    python -m cluster_source.logsetup split cluster_source.log [--dir logs]
"""

from __future__ import annotations

import argparse
import gzip
import io
import logging
import os
import re
import shutil
import sys
from datetime import date
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path

from cluster_source.config import LogConfig

LOG_NAME = "cluster_source.log"
#: Старое место лога (до SPEC-0015) — рабочий каталог процесса.
LEGACY_LOG = Path(LOG_NAME)
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
#: Уровень сжатия: 6 — почти как 9 по размеру, но в разы быстрее.
GZIP_LEVEL = 6
_LINE_DAY = re.compile(rb"^(\d{4}-\d{2}-\d{2}) \d{2}:\d{2}:\d{2}")

logger = logging.getLogger(__name__)


def gz_name(name: str) -> str:
    """Имя файла прошедшего дня: ``cluster_source.log.YYYY-MM-DD`` → ``….gz``."""
    return name + ".gz"


def gz_rotate(source: str, dest: str) -> None:
    """Сжать файл прошедшего дня в ``dest`` и удалить исходный (SPEC-0015 G-1).

    Пишется во временный файл и переименовывается: недописанный ``dest`` после
    сбоя заблокировал бы ротацию (``TimedRotatingFileHandler`` пропускает её,
    если файл с датой уже есть).
    """
    tmp = dest + ".tmp"
    with open(source, "rb") as src, gzip.open(tmp, "wb", compresslevel=GZIP_LEVEL) as dst:
        shutil.copyfileobj(src, dst)
    os.replace(tmp, dest)
    os.remove(source)


def make_file_handler(cfg: LogConfig) -> TimedRotatingFileHandler:
    """Файловый обработчик с суточной ротацией и сроком хранения (SPEC-0015 G-1, G-2)."""
    cfg.dir.mkdir(parents=True, exist_ok=True)
    handler = TimedRotatingFileHandler(
        cfg.dir / LOG_NAME,
        when="midnight",
        backupCount=cfg.retention_days,
        encoding="utf-8",
    )
    handler.namer = gz_name
    handler.rotator = gz_rotate
    return handler


def setup_logging(cfg: LogConfig | None = None) -> None:
    """Лог в stdout и, если задан ``cfg``, в файл с ротацией."""
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    if cfg is not None:
        handlers.insert(0, make_file_handler(cfg))
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT, handlers=handlers, force=True)
    if cfg is not None and LEGACY_LOG.exists():
        if LEGACY_LOG.resolve() != (cfg.dir / LOG_NAME).resolve():
            logger.warning(
                "Старый лог ./%s не перенесён в %s/ — см. SPEC-0015 "
                "(python -m cluster_source.logsetup split %s)",
                LOG_NAME,
                cfg.dir,
                LOG_NAME,
            )


def split_log(source: Path, dest_dir: Path, today: date | None = None) -> dict[str, int]:
    """Разложить старый лог по дням в схему ротации; ``{день: строк}`` (SPEC-0015 G-3).

    Прошедшие дни — в ``cluster_source.log.YYYY-MM-DD.gz``, сегодняшний — в начало
    текущего ``cluster_source.log``. Строки без времени (трассировки) — к дню
    предыдущей строки. Исходный файл не трогается. Если какой-либо ``.gz`` дня уже
    есть — :class:`FileExistsError` до записи чего-либо. Процесс сбора должен быть
    остановлен.
    """
    today_iso = (today or date.today()).isoformat()
    days = _scan_days(source)
    current = dest_dir / LOG_NAME
    clash = [dest_dir / gz_name(f"{LOG_NAME}.{d}") for d in days if d != today_iso]
    existing = [str(p) for p in clash if p.exists()]
    if existing:
        raise FileExistsError(f"Файлы дней уже есть: {', '.join(existing)}")
    dest_dir.mkdir(parents=True, exist_ok=True)

    counts: dict[str, int] = {}
    today_tmp = dest_dir / (LOG_NAME + ".split.tmp")
    out: io.BufferedIOBase | None = None
    out_day: str | None = None
    pending: list[bytes] = []  # строки до первой строки со временем
    try:
        with open(source, "rb") as src:
            for line in src:
                match = _LINE_DAY.match(line)
                day = match.group(1).decode() if match else out_day
                if day is None:
                    pending.append(line)
                    continue
                if day != out_day:
                    if out is not None:
                        out.close()
                    out = _open_day(dest_dir, day, today_iso, today_tmp)
                    out_day = day
                    for held in pending:
                        out.write(held)
                        counts[day] = counts.get(day, 0) + 1
                    pending = []
                assert out is not None
                out.write(line)
                counts[day] = counts.get(day, 0) + 1
    finally:
        if out is not None:
            out.close()
    if today_tmp.exists():
        if current.exists():  # процесс уже успел написать сегодня — его строки после старых
            with open(today_tmp, "ab") as dst, open(current, "rb") as src_cur:
                shutil.copyfileobj(src_cur, dst)
        os.replace(today_tmp, current)
    return counts


def _scan_days(source: Path) -> list[str]:
    days: list[str] = []
    seen: set[str] = set()
    with open(source, "rb") as src:
        for line in src:
            match = _LINE_DAY.match(line)
            if match:
                day = match.group(1).decode()
                if day not in seen:
                    seen.add(day)
                    days.append(day)
    return days


def _open_day(dest_dir: Path, day: str, today_iso: str, today_tmp: Path) -> io.BufferedIOBase:
    if day == today_iso:
        return open(today_tmp, "ab")
    # "ab": день может встретиться в старом логе не одним куском (gzip из нескольких
    # частей читается zcat/zgrep как один файл).
    path = dest_dir / gz_name(f"{LOG_NAME}.{day}")
    return gzip.open(path, "ab", compresslevel=GZIP_LEVEL)


def _cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m cluster_source.logsetup")
    sub = parser.add_subparsers(dest="command", required=True)
    split = sub.add_parser("split", help="разложить старый лог по дням (SPEC-0015)")
    split.add_argument("source", type=Path)
    split.add_argument("--dir", type=Path, default=LogConfig().dir)
    args = parser.parse_args(argv)
    counts = split_log(args.source, args.dir)
    total = sum(counts.values())
    first, last = (min(counts), max(counts)) if counts else ("—", "—")
    print(f"Перенесено строк {total}, дней {len(counts)} ({first} … {last}) в {args.dir}/")
    return 0


if __name__ == "__main__":
    sys.exit(_cli())
