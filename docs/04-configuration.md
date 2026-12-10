# 4. Конфигурация

## 4.1. Выбор файла

`main()` читает конфигурацию из текущего рабочего каталога:

1. `config.local.yaml` — если существует (в `.gitignore`, для токена и
   локальных путей);
2. иначе `config.yaml`.

Файлы не объединяются: используется ровно один. Переменные окружения не
читаются (параметр `AppConfig.from_yaml(token=...)` существует, но `main()`
его не передаёт).

JSON Schema файла: [contracts/schemas/config.schema.json](contracts/schemas/config.schema.json).
Код не валидирует конфигурацию по схеме; схема служит документацией и
может применяться внешним валидатором, например:

```bash
check-jsonschema --schemafile docs/contracts/schemas/config.schema.json config.yaml
```

## 4.2. Параметры верхнего уровня

| Ключ YAML | Тип | По умолчанию | Поле `AppConfig` | Используется | Описание |
|-----------|-----|--------------|------------------|--------------|----------|
| `TOKEN` (или `token`) | string | `""` | `token` | SDK, REST, `history-trades` | Токен T-Investments. Пустое значение или `your-token-here` → предупреждение при старте, стриминг не работает |
| `data_dir` | string (путь) | `data` | `data_dir` | репозитории | Корень данных; хранилище — `{data_dir}/history` (`storage_root`). Относительный путь — от рабочего каталога |
| `batch.flush_interval_sec` | number | `5.0` | `batch.flush_interval_sec` | консьюмер | Период записи пакета, с: тики попадают в SQLite не реже раза за интервал ([5.5](05-realtime-collection.md#55-консьюмер-пакетная-запись)) |
| `batch.batch_size` | integer | `1000` | `batch.batch_size` | консьюмер | Размер пакета, при котором запись выполняется немедленно |
| `archiver.run_hour_utc` | integer 0–23 | `0` | `archiver.run_hour_utc` | планировщик | Час ежесуточного обслуживания (догрузка + архивация), UTC |
| `archiver.run_minute_utc` | integer 0–59 | `5` | `archiver.run_minute_utc` | планировщик | Минута ежесуточного обслуживания, UTC |
| `history_check_days` | integer ≥ 1 | `14` | `history_check_days` | догрузка | Окно в днях (включая сегодняшний) для догрузки отсутствующих и перекачки отмеченных дней; более старые отметки снимаются |
| `futures_contracts` | integer, 0 или ≥ 2 | `2` | `futures_contracts` | `contracts.contract_storages` | Сколько ближайших контрактов каждого непрерывного фьючерса хранить отдельно ([SPEC-0014](specs/0014-roll-by-volume-and-contracts.md)); 0 — не хранить |
| `iss.enabled` | boolean | `true` | `iss.enabled` | `amain` | Собирать ленту Мосбиржи из ISS ([SPEC-0003](specs/0003-iss-collection.md)) |
| `iss.poll_interval_sec` | number | `60` | `iss.poll_interval_sec` | `IssCollector` | Пауза между циклами догонки ленты, с (только когда оба рынка догнаны, SPEC-0003 G-6) |
| `signals.enabled` | boolean | `false` | `signals.enabled` | `amain` | Сигналы по объёмам и их публикация в Redis Stream ([SPEC-0008](specs/0008-volume-signals.md)) |
| `signals.redis.host` / `port` / `db` | string / integer / integer | `127.0.0.1` / `6379` / `0` | `signals.redis.*` | `EventPublisher` | Redis робота; пароль — только переменная окружения `CLUSTER_SOURCE_REDIS_PASSWORD` |
| `signals.redis.stream` | string | `cluster.events` | `signals.redis.stream` | `EventPublisher` | Redis Stream событий ([AsyncAPI](contracts/asyncapi/cluster-source-events.asyncapi.yaml)) |
| `signals.redis.retention_days` | integer | `90` | `signals.redis.retention_days` | `EventPublisher` | Хранение событий: ежесуточный `XTRIM MINID`; столько же хранятся сигналы в `_signals.sqlite3` |
| `signals.verify_deadline_min` | number | `20` | `signals.verify_deadline_min` | `SignalEngine` | Срок итога проверки сигнала после конца окна (SPEC-0001 G-2) |
| `signals.baseline_days` / `baseline_min_days` | integer | `20` / `5` | `signals.*` | `compute_norms` | Окно норм (`get_baseline_days`) и минимум дней, без которого детекторы инструмента выключены |
| `signals.large_aggressor_percentile` | number | `99.97` | `signals.*` | `LargeAggressorDetector` | Перцентиль размера родительской заявки по режиму торгов |
| `signals.volume_spike_ratio` / `volume_spike_percentile` | number | `5` / `99` | `signals.*` | `VolumeSpikeDetector` | Объём минуты ≥ ratio × медиана той же минуты дня и ≥ перцентиля минутных объёмов режима |
| `signals.level_bar_minutes` | integer | `5` | `signals.*` | `LevelDetector` | Бар кластерных сигналов, минут |
| `signals.stacked_ratio` / `stacked_levels` / `stacked_level_percentile` | number / integer / number | `3` / `5` / `50` | `signals.*` | `stacked_imbalances` | Диагональный дисбаланс ≥ ratio на ≥ levels уровнях подряд; доминирующий объём уровня ≥ перцентиля объёмов уровня по нормам |
| `signals.absorption_percentile` / `absorption_close_ticks` | number / integer | `99` / `2` | `signals.*` | `absorptions` | Поглощение: объём стороны на экстремуме ≥ перцентиля; закрытие не ближе N шагов к экстремуму |
| `signals.daily_budget` | object | `large_aggressor: 3`, `volume_spike: 3`, `stacked_imbalance: 3`, `absorption: 1` | `signals.daily_budget.{детектор}` | `compute_norms` | Бюджет частоты ([SPEC-0008](specs/0008-volume-signals.md) G-7): сигналов детектора в среднем на торговый день окна норм — порог поднимается от базового (перцентили выше), пока находок не больше бюджета; `null` — без бюджета. Итого до 10 на инструмент |
| `signals.regimes` | object | акции и FORTS: утро 06:50–09:00, основная 09:00–19:00, вечер 19:00–24:00 (по расписанию биржи, SPEC-0012) | `signals.regimes.{shares,forts}.{режим}: [начало, конец]` | `schedule.Regimes` | Режимы торгов МСК для норм — запасные: если для дня есть расписание T-Invest, режимы берутся из него (с аукционами `auction`, SPEC-0012); суббота и воскресенье — `weekend` |
| `log.dir` / `log.retention_days` | string / integer | `logs` / `180` | `log.*` | `logsetup.setup_logging` | Каталог лога (относительно рабочего каталога процесса) и сколько файлов прошедших дней хранить; ротация раз в сутки в полночь местного времени, прошедший день — `cluster_source.log.YYYY-MM-DD.gz` ([SPEC-0015](specs/0015-log-rotation.md)) |
| `api.enabled` / `api.port` | boolean / integer | `false` / `8103` | `api.*` | `api.start_api` | REST API только для чтения для UI ([SPEC-0016](specs/0016-read-api.md)): только `127.0.0.1`, ключ — только переменная окружения `CLUSTER_SOURCE_API_TOKEN` (без неё сервер не стартует, сбор работает) |
| `bars.classifier_version` | string | `bars-v1` | `bars.classifier_version` | `reader.get_cluster_bars` | Версия правил кластерных баров ([SPEC-0017](specs/0017-cluster-bars.md) G-6): в каждом баре; менять при любой правке правил или параметров `bars.*`, кроме `timeframes` |
| `bars.timeframes` | array | `[5m, 15m, 1h]` | `bars.timeframes` | `api.ReadApi.bars` | Таймфреймы `GET /api/v1/bars` из `1m`, `5m`, `15m`, `1h`; сетка — UTC от эпохи, как свечи робота |
| `bars.level_step_ticks` / `bars.level_step_ticks_by_instrument` | integer / object | `1` / `{}` | `bars.*` | `cluster_bars.build_footprints` | Шаг уровней footprint бара в тиках инструмента; по `id` из `tickers` — отдельный шаг (`{Si: 5}`); метка зависит от шага |
| `bars.min_body_levels` | integer | `1` | `bars.min_body_levels` | `cluster_bars.classify` | Тело меньше — доджи, метка `NONE` |
| `bars.super_min_gap_levels` | integer | `1` | `bars.super_min_gap_levels` | `cluster_bars.classify` | Минимальная дырка (уровней между POC и телом) супер-бара |
| `bars.poc_tie` | string | `nearest_to_body` | `bars.poc_tie` | `cluster_bars.classify` | Ничья POC: ближе к телу, затем к середине тела, симметричная — `NONE`; другого значения в `bars-v1` нет |
| `bars.stream.enabled` | boolean | `false` | `bars.stream.enabled` | `main.amain` | Поток кластерных баров `cluster.bars` в Redis ([SPEC-0018](specs/0018-cluster-bars-stream.md)); соединение — `signals.redis` (`host`, `port`, `db`), пароль — `CLUSTER_SOURCE_REDIS_PASSWORD`; `signals.enabled` не нужен |
| `bars.stream.stream` | string | `cluster.bars` | `bars.stream.stream` | `BarStream` | Имя Redis Stream ([AsyncAPI](contracts/asyncapi/cluster-source-events.asyncapi.yaml), канал `clusterBars`) |
| `bars.stream.retention_days` | integer | `7` | `bars.stream.retention_days` | `BarStream` | Ежесуточный `XTRIM MINID` и чистка outbox `_bars.sqlite3` |
| `bars.stream.instruments` | list | `[]` | `bars.stream.instruments` | `BarStream` | `id` из `tickers`; пусто — все инструменты `config.yaml` |
| `bars.stream.settle_sec` | number | `2` | `bars.stream.settle_sec` | `BarStream` | Бар готов к `preliminary`, когда коллектор записал всё, что пришло до закрытия бара + столько секунд (G-6) |
| `bars.stream.catch_up_hours` | number | `24` | `bars.stream.catch_up_hours` | `BarStream` | Догон `preliminary` после простоя не глубже |
| `bars.stream.final_horizon_days` | number | `3` | `bars.stream.final_horizon_days` | `BarStream` | Дольше бар ревизию `final` не ждёт (`BARS_FINAL_EXPIRED`) |
| `keep_awake` | boolean | `true` | `keep_awake` | `main` | macOS: запрещать сон по простою, пока работает процесс (`caffeinate -i -w PID`, [SPEC-0010](specs/0010-keep-awake.md)) |
| `tickers` | array | `[]` | `instruments` | все компоненты | Список инструментов (4.3) |

## 4.3. Элемент `tickers[]`

| Ключ | Тип | Обязателен | По умолчанию | Поле `Instrument` | Описание |
|------|-----|------------|--------------|-------------------|----------|
| `id` | string | да | — | `id` | Тикер акции/контракта или код базового актива непрерывного фьючерса (регистр важен: `Si`, а не `SI`) |
| `type` | enum | да | — | `type` | `share` \| `futures_contract` \| `continuous_futures` |
| `tick_size` | number > 0 | нет | `0.01` | `tick_size` | Шаг цены для округления footprint |
| `lot_size` | integer ≥ 1 | нет | `1` | `lot_size` | Размер лота; справочное поле ([L-09](12-known-issues.md#l-09)) |
| `contracts` | integer, 0 или ≥ 2 | нет | `futures_contracts` | `contracts` | Только `continuous_futures`: число хранимых ближайших контрактов актива (SPEC-0014); у BR и NG — 3 (месячные контракты) |

Неизвестное значение `type` вызывает `ValueError` при запуске. Неизвестные
ключи игнорируются.

Если два элемента имеют одинаковый `storage_name`, в `amain` остаётся один
репозиторий на ключ, но коллекторов создаётся два — дубликатов в списке
следует избегать.

## 4.4. Пример

```yaml
TOKEN: "t.xxxxxxxx"            # лучше хранить в config.local.yaml
data_dir: "/srv/cluster-source"

batch:
  flush_interval_sec: 5
  batch_size: 1000

archiver:                      # ночное обслуживание, UTC
  run_hour_utc: 0
  run_minute_utc: 5

history_check_days: 14

tickers:
  - id: "SBER"
    type: "share"
    tick_size: 0.01
    lot_size: 1
  - id: "Si"
    type: "continuous_futures"   # данные в {data_dir}/history/Si_CONTINUOUS/
    tick_size: 1.0
    lot_size: 1000
```

## 4.5. Выбор `type`

| Нужно | `type` | `id` | Как выбирается контракт |
|-------|--------|------|-------------------------|
| Акция основной секции MOEX | `share` | тикер, напр. `SBER` | Точное совпадение тикера; приоритет класса `TQBR`, затем `SPBXM` |
| Конкретный фьючерсный контракт | `futures_contract` | полный тикер, напр. `SiZ6` | Точное совпадение тикера среди фьючерсов |
| Склейка контрактов | `continuous_futures` | код базового актива, напр. `Si` | Контракт с тикером `{id}{код месяца}{год}` (например `SiZ6`) и ближайшим последним днём торгов (`last_trade_date`) не раньше текущего дня ([SPEC-0013](specs/0013-active-contract-last-trade.md)) |
