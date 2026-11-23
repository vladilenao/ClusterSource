# Документация ClusterSource

ClusterSource — сервис сбора тиковых данных (обезличенных сделок) из API
T-Investments с гибридным хранением: SQLite («горячее», последние 7 дней) +
Parquet («холодное», история). Данные потребляет торговый робот через
функцию построения footprint-матрицы `get_cluster_data()`.

## Порядок чтения

| № | Документ | Отвечает на вопрос | Для кого |
|---|----------|--------------------|----------|
| 1 | [01-overview.md](01-overview.md) | Что делает система и где её границы | все |
| 2 | [02-architecture.md](02-architecture.md) | Из каких компонентов состоит, как они связаны и запускаются | разработчик |
| 3 | [03-data-model.md](03-data-model.md) | Какие сущности и форматы хранения, как объекты маппятся друг на друга | разработчик, потребитель данных |
| 4 | [04-configuration.md](04-configuration.md) | Как настроить `config.yaml` | оператор |
| 5 | [05-realtime-collection.md](05-realtime-collection.md) | Как собираются тики в реальном времени | разработчик |
| 6 | [06-history-backfill.md](06-history-backfill.md) | Как догружаются пропущенные дни | разработчик |
| 7 | [07-archiving.md](07-archiving.md) | Как данные переходят из SQLite в Parquet и удаляются | разработчик, оператор |
| 8 | [08-footprint-reader.md](08-footprint-reader.md) | Как торговый робот читает данные | потребитель данных |
| 9 | [09-external-integrations.md](09-external-integrations.md) | Какие внешние API используются и по каким контрактам | разработчик |
| 10 | [10-operations.md](10-operations.md) | Как установить, запустить, диагностировать | оператор |
| 11 | [11-development.md](11-development.md) | Как вести разработку и не сломать инварианты | разработчик |
| 12 | [12-known-issues.md](12-known-issues.md) | Какие ограничения действуют и какие расхождения исправлены | все |

## Спецификации задач

Изменения поведения начинаются со спецификации в [specs/](specs/README.md):
формат, статусы, реестр и трассировка `SPEC-NNNN G-N` в коде и тестах.
Сквозные гарантии достоверности данных —
[SPEC-0001](specs/0001-data-guarantees.md).

## Машиночитаемые контракты

```
docs/contracts/
├── openapi/
│   ├── t-invest-rest.openapi.yaml          # OpenAPI 3.1: history-trades + REST-фолбэки
│   ├── moex-iss.openapi.yaml               # OpenAPI 3.1: лента сделок и дневные итоги Мосбиржи (ISS)
│   └── cluster-source-read.openapi.yaml    # OpenAPI 3.1: REST API только для чтения для UI (SPEC-0016)
├── asyncapi/
│   └── t-invest-market-data-stream.asyncapi.yaml  # AsyncAPI 3.0: gRPC MarketDataStream (сделки)
└── schemas/                                # JSON Schema 2020-12
    ├── config.schema.json                  # config.yaml
    ├── tick.schema.json                    # строка тика (Tick / SQLite / Parquet)
    ├── footprint-row.schema.json           # строка результата get_cluster_data()
    └── history-trade-record.schema.json    # строка CSV архива history-trades
```

## Конвенции документации

- **Источник истины — код** в `src/cluster_source/`. Документация описывает
  фактическое поведение. Действующие ограничения имеют идентификатор `L-NN`,
  исправленные расхождения — `KI-NN`; оба списка ведутся в
  [12-known-issues.md](12-known-issues.md).
- Все время — **UTC**. «День» — календарные сутки UTC `[00:00, 24:00)`.
- `today` — полночь текущих суток UTC; `today-N` — полночь на N суток раньше.
- Имена в `моноширинном` шрифте совпадают с идентификаторами в коде.

## Глоссарий

| Термин | Определение |
|--------|-------------|
| Тик | Одна обезличенная сделка: время, цена, объём (в лотах), направление, идентификатор. В коде — `Tick`. |
| Горячее хранилище | SQLite-файл инструмента `data/history/_sqlite/{storage}.sqlite3`, таблица `ticks_hot_store`, режим WAL. |
| Холодное хранилище | Parquet-файлы инструмента `data/history/{storage}/{YYYY-MM-DD}.parquet`, один файл на день. |
| `storage_name` (ключ хранения) | Имя каталога/файлов и значение колонки `ticker`. Для `continuous_futures` — `{id}_CONTINUOUS`, иначе `id`. |
| Непрерывный фьючерс | Логический инструмент (`Si`, `RI`, …), который в каждый момент отображается на контракт с ближайшим последним днём торгов (SPEC-0013), а данные пишутся под одним ключом `{id}_CONTINUOUS`. |
| FIGI | Идентификатор инструмента в T-Investments; используется для подписки на стрим и `GetLastTrades`. |
| Ключ архива (`TICKER_CLASS`) | Параметр `instrumentId` сервиса `history-trades`, например `SBER_TQBR`, `SiZ6_SPBFUT`. |
| Догрузка (backfill) | Скачивание дней, которых нет ни в одном хранилище, при старте и в ночном обслуживании. |
| Перекачка | Замена данных неполного (отмеченного) дня данными официального архива. |
| Ночное обслуживание | Догрузка + архивация по расписанию `archiver.*` (по умолчанию 00:05 UTC) и при старте. |
| Архивация | Перенос дня из SQLite в Parquet с последующей очисткой SQLite за окном удержания. |
| Footprint / кластер | Матрица «интервал времени × цена» с объёмами покупок и продаж. |
| Delta | `buy_volume − sell_volume` в ячейке footprint. |
| COMPROMISED | Устаревший маркер разрыва числовых `trade_id` (удалён в SPEC-0005); причина `compromised` может встречаться в старых отметках `days_to_refresh`. |
| Отметка для перекачки | Строка таблицы `days_to_refresh`: день неполон (`stream_gap`, `partial_backfill`; устаревшая `compromised`) или сохранён до биржевого фильтра (`dealer_cleanup`). |
| FINAL | Окончательный статус торгового дня инструмента: число сделок и объём совпали с эталоном биржи ([SPEC-0006](specs/0006-final-day.md)). Пороги и базовые уровни считаются только по FINAL-дням. |
| Вердикт сверки | `VERIFIED` / `REPAIRED` / `GAP` минуты после сверки с лентой Мосбиржи ([SPEC-0005](specs/0005-iss-reconciliation.md)). |
| Биржевая / дилерская сделка | Биржевая — сделка Мосбиржи (`TRADE_SOURCE_EXCHANGE`); дилерская — сделка внутреннего рынка Т-Банка (`TRADE_SOURCE_DEALER`). Хранятся только биржевые ([SPEC-0002](specs/0002-exchange-only-trades.md)). |
