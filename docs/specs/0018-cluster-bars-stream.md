# SPEC-0018: Поток cluster.bars

**Статус:** В работе · согласовано 2026-12-10 · **Обновлено:** 2026-12-10 · **Зависит от:** SPEC-0001, 0004, 0005, 0006, 0008, 0014, 0016, 0017

## Зачем

Этап КБ3 плана «Кластерная стратегия разворота». SPEC-0017 дал классификатор
`bars-v1` и `GET /api/v1/bars`; робот в реальном времени по сети к API не
ходит (спецификация стратегии, разд. 1 «Почему не иначе»). Ядро робота (КБ5)
читает Redis Stream группой потребителей, как сейчас `cluster.events`,
сохраняет бары у себя и отдаёт контурам. На тике стратегия ждёт кластерный
бар до `cluster_bar_wait_secs` (~20 с) после закрытия свечи брокера, иначе
входа нет (`cluster_bar_missing`, разд. 7).

`cluster.events` (SPEC-0008) для этого не подходит: он разреженный — событие
есть, только когда детектор что-то нашёл. Нужна запись на **каждый** закрытый
бар, в том числе `NONE`, чтобы робот отличал «данных нет» от «бар обычный».

Факты, на которые опирается задержка:
- коллектор пишет тики пакетом раз в `batch.flush_interval_sec` = 5 с
  (`collector.py:320`, `_consumer`); до записи бар из хранилища не построить;
- сверка с лентой Мосбиржи идёт раз в минуту по минутам не моложе
  «сейчас − 16 мин» (`reconcile.py:35`, `SETTLE`) — `verified_until`, а значит
  ревизия `final`, приходит через ~17–18 мин после закрытия бара;
- построение бара — тот же `reader.get_cluster_bars`, что и в API (SPEC-0017
  G-1, G-5): 5m-бары SBER за 7 дней — 1,7 с, т. е. окно в час — доли секунды.

## Делаем / Не делаем

**Делаем:**
- Redis Stream `cluster.bars`: запись на каждый закрытый бар каждого
  таймфрейма `bars.timeframes` инструментов `config.yaml`, ревизии
  `preliminary` и `final`;
- запись = `ClusterBar` из `GET /api/v1/bars` (тот же объект, та же схема) в
  конверте `cluster.events`;
- outbox в SQLite до `XADD`, повтор, `XTRIM MINID` — механика SPEC-0008;
- поле `uid` (T-Invest `instrument_uid`) в баре — и в потоке, и в `/bars`;
- флаг `bars.stream.enabled` (по умолчанию `false`).

**Не делаем:**
- повторную публикацию бара, изменённого после ревизии `final` (ночная
  перекачка дня, вердикт дня `FINAL`): поток — запись того, что было известно
  в реальном времени; история берёт бары через `GET /api/v1/bars` (КБ4) —
  открытый вопрос 1;
- бары без сделок (SPEC-0017: нет сделок — нет бара, как у свечей брокера);
- бары хранилищ контрактов SPEC-0014 (`SiH7`, …) — только инструменты
  `config.yaml`, как сигналы и API (с 2026-12-10 — делает
  [SPEC-0019](0019-contract-bars.md): фьючерсы в потоке идут из хранилищ
  контрактов, непрерывный ряд с хранилищами — нет);
- приём в роботе, `cluster_bar_wait_secs`, хранение у робота — КБ5;
- новый классификатор или правила: всё по SPEC-0017 (G-1 этой спеки).

## Термины

- **Закрытие бара** `T = open_time + tf`.
- **Водяной знак записи** коллектора `flushed_through` — момент начала
  последней успешной записи пакета, при котором очередь коллектора была пуста:
  все сделки, полученные из стрима до этого момента, уже в SQLite.
- **Готовность** бара к `preliminary`: `flushed_through ≥ T + settle_sec`
  (`settle_sec` = 2 с — запас на доставку последних сделок бара стримом).
- **Задержка публикации** — `published_at − T` записи `preliminary`.

## Гарантии

- **G-1. Тот же бар, что в API.** Запись потока ДОЛЖНА строиться
  `reader.get_cluster_bars` (тики `load_ticks`, классификатор
  `cluster_bars.classify`, качество `bar_quality` — SPEC-0017 G-1) и
  сериализоваться той же функцией, что ответ `/bars`: поле `bar` записи —
  объект `ClusterBar` из OpenAPI, включая `_links`. Ни одного поля, которого
  нет в `ClusterBar`, ни одного вычисления бара вне `get_cluster_bars`.
- **G-2. Каждый закрытый бар.** Для каждого инструмента `config.yaml`
  (или `bars.stream.instruments`) и каждого `tf` из `bars.timeframes` каждый
  закрытый бар, у которого есть сделки, ДОЛЖЕН получить хотя бы одну запись,
  включая бары с меткой `NONE` и `quality` не `ok`. Бар без `secid` (нет
  решения ролла) не публикуется и даёт `BARS_NO_SECID` — робот не может его
  сопоставить.
- **G-3. Ревизии.** Бар ДОЛЖЕН публиковаться с `revision = preliminary`, как
  только он готов (термины), если `get_cluster_bars` даёт `preliminary`, и с
  `revision = final`, как только он становится `final` по правилу SPEC-0017
  (`T ≤ verified_until` или вердикт дня `FINAL`). На бар — не больше одной
  записи каждой ревизии. Бар, уже `final` к первой сборке (догон после
  простоя), получает только `final`. `final` несёт данные бара на момент
  публикации (после дозаливки `REPAIRED` метка может отличаться от
  `preliminary`).
- **G-4. Идемпотентность.** `event_id` ДОЛЖЕН быть детерминированным:
  sha256 от `cluster_source/1/cluster_bar/cluster_bar/{ticker}/{timeframe}/{open_time}/{revision}/{classifier_version}`.
  Повтор публикации (outbox, рестарт) несёт тот же `event_id`; другая версия
  классификатора — другой `event_id`.
- **G-5. Доставка.** Запись ДОЛЖНА попасть в outbox (SQLite `_bars.sqlite3`)
  до `XADD` и НЕ ДОЛЖНА теряться при недоступности Redis или рестарте
  (at-least-once); порядок — по `seq` outbox, `preliminary` бара — раньше его
  `final`. Повтор — не раньше чем через 1 с с удвоением до 60 с; раз в сутки —
  точный `XTRIM MINID` (время Redis − `bars.stream.retention_days`), без
  `MAXLEN`; из outbox удаляется доставленное старше срока. Как SPEC-0008 G-5.
- **G-6. Задержка.** При работающих стриме, коллекторе и Redis запись
  `preliminary` СЛЕДУЕТ публиковать не позже 10 с после закрытия бара (p95
  за день) и ДОЛЖНА — не позже 15 с; дольше — `BARS_LATE` в логе. Ожидание
  робота 20 с оставляет запас ≥ 5 с. Бар НЕ ДОЛЖЕН публиковаться раньше
  готовности: иначе в `preliminary` не хватит последних сделок.
- **G-7. Сбор не ждёт поток.** Сборка и публикация баров — отдельная фоновая
  задача, читающая SQLite (WAL); она НЕ ДОЛЖНА вызываться из `deliver` или
  консьюмера коллектора и НЕ ДОЛЖНА задерживать их. Ошибка сборки бара
  инструмента — ERROR `BARS_BUILD_FAILED`, курсор этого инструмента и `tf`
  не двигается, остальные идут дальше; упавший цикл перезапускается
  (`BARS_STREAM_FAILED`), как SPEC-0008 G-8. Недоступный Redis копит outbox,
  сборку не останавливает.
- **G-8. `uid` бара.** Бар ДОЛЖЕН нести `uid` — T-Invest `instrument_uid`
  инструмента биржи дня бара (`secid`; у непрерывного фьючерса — контракт
  решения ролла), или `null`, если он неизвестен. `uid` берётся только из
  сохранённого соответствия `secid → uid` (`MarketDataRepository`), без сети
  на чтении.
- **G-9. Включение.** При `bars.stream.enabled = false` (по умолчанию)
  ClusterSource НЕ ДОЛЖЕН открывать соединение с Redis для баров, создавать
  `_bars.sqlite3` и поднимать фоновую задачу.

## Поведение

**Сценарий: обычный 5m-бар**
- Дано: SBER, `tf = 5m`, бар 10:00–10:05 UTC, сделки шли весь бар.
- Когда: консьюмер SBER записал пакет, начатый в 10:05:03 при пустой очереди
  (`flushed_through = 10:05:03 ≥ 10:05:00 + 2 с`).
- Тогда: на ближайшем проходе (раз в 1 с) бар собран `get_cluster_bars`,
  `revision = preliminary`, запись в outbox и `XADD cluster.bars` — примерно в
  10:05:04–10:05:09; около 10:22–10:23 сверка сдвинула `verified_until`
  за 10:05 — запись `final`.

**Сценарий: бар с неполной минутой**
- Дано: в баре минута 10:02 помечена `stream_gap`.
- Тогда: `preliminary` публикуется как обычно с `quality = degraded`,
  `label = NONE`, `none_reason = quality` — робот видит «данных нет», а не
  отсутствие бара. `final` тоже `degraded`, если день ещё не `FINAL`.

**Сценарий: Redis недоступен 3 минуты**
- Тогда: бары собираются вовремя и ждут в outbox; в логе
  `BARS_PUBLISH_FAILED` не чаще раза в минуту; после восстановления
  записи уходят по порядку с теми же `event_id`. Робот к этому времени уже
  пропустил входы по этим барам (`cluster_bar_missing`) — так и задумано.

**Сценарий: рестарт процесса**
- Дано: процесс стоял с 10:07 до 10:31.
- Тогда: курсоры `preliminary` в `_bars.sqlite3` стоят на 10:05; после старта
  бары, которые уже `final` (сверка прошла, примерно до 10:14), получают
  только `final`, остальные до 10:30 — `preliminary`, а `final` позже.
  Догон — не глубже `bars.stream.catch_up_hours`
  (по умолчанию 24 ч); первый запуск ставит курсоры на текущее время и историю
  не переигрывает.

**Сценарий: хвост вечерней сессии**
- Дано: бар 20:40–20:45 UTC (23:40–23:45 МСК), лента ISS кончилась в 23:44:40.
- Тогда: `preliminary` — сразу; `final` — когда сверка или ночной вердикт
  дня (SPEC-0011, SPEC-0006) сделают бар `final`. Если бар не стал `final` за
  `bars.stream.final_horizon_days` (3 дня), курсор `final` проходит его,
  `BARS_FINAL_EXPIRED` с числом баров; у робота остаётся `preliminary`.

**Сценарий: час, когда закрываются все таймфреймы**
- Дано: 11:00, `timeframes = [5m, 15m, 1h]`, 56 инструментов.
- Тогда: на инструмент тики читаются один раз (окно самого длинного
  закрывшегося `tf`), бары всех трёх `tf` строятся из них; инструменты идут по
  одному в потоке (`asyncio.to_thread`) — коллектор и API не делят с этим
  слот. Задержка последнего инструмента — в пределах G-6 (проверяется
  замером, приёмка A-9).

## Данные и контракты

### Запись `cluster.bars`

Контракт — канал `clusterBars` в
[cluster-source-events.asyncapi.yaml](../contracts/asyncapi/cluster-source-events.asyncapi.yaml)
(тот же файл, что `cluster.events`: один конверт и один сервер для робота;
версия контракта 1.0.0 → 1.1.0). Поля Redis Stream — строки; `bar` —
JSON-строка.

| Поле | Значение |
|------|----------|
| `schema_version` | `1` |
| `event_id` | G-4 |
| `source` | `cluster_source` |
| `category` | `cluster_bar` |
| `event_type` | `cluster_bar` |
| `ticker` | ключ хранения (`SBER`, `Si_CONTINUOUS`) = `bar.instrument` |
| `secid` | тикер биржи дня бара = `bar.secid` |
| `uid` | `instrument_uid` = `bar.uid`; поля нет, если `uid` неизвестен |
| `timeframe` | = `bar.timeframe` |
| `open_time` | = `bar.open_time` |
| `revision` | = `bar.revision` |
| `classifier_version` | = `bar.classifier_version` |
| `timestamp` | закрытие бара `T` (время рынка, как у `cluster.events`) |
| `published_at` | `Redis TIME` перед успешным `XADD` |
| `bar` | объект `ClusterBar` (OpenAPI `cluster-source-read`), как элемент `bars` ответа `/api/v1/bars` |

Плоские поля дублируют ключ бара, чтобы потребитель мог фильтровать без
разбора JSON; расхождение плоского поля и `bar` — нарушение контракта
(тест A-1).

**Потребитель (робот, КБ5).** Своя группа: `XGROUP CREATE cluster.bars
robot-v1 0-0 MKSTREAM`; pending после рестарта — с `0`, новые — с `>`;
`XACK` — после идемпотентной записи по `event_id`. Ключ бара у робота —
(`uid`, иначе `secid`) + `timeframe` + `open_time` + `classifier_version`;
`final` заменяет `preliminary`, `preliminary` после `final` того же ключа
игнорируется (G-3 не исключает перестановку при догоне).

**Объём.** 56 инструментов × (5m ≈ 200 + 15m ≈ 70 + 1h ≈ 18 баров за
торговый день) × 2 ревизии ≈ 32 тыс. записей в день, запись ≈ 1,2 КБ —
≈ 40 МБ памяти Redis в день. Поэтому хранение `cluster.bars` — 7 суток
(≈ 0,3 ГБ), а не 90 как у `cluster.events`: робот хранит бары у себя, история
берёт их из API через эмулятор.

### `uid` (открытый вопрос КБ1 № 2)

- **Где взять.** `main._resolve_figis` уже получает `uid` для текущего
  `secid` каждого инструмента (у непрерывного фьючерса — контракт решения
  ролла); дозагрузка фьючерсов (`autoload`, справочник с
  `INSTRUMENT_STATUS_ALL`) знает `uid` всех контрактов, в том числе истёкших.
- **Где хранить.** Новая таблица инструмента `instrument_uids (secid TEXT
  PRIMARY KEY, uid TEXT NOT NULL, figi TEXT, updated_at TEXT)` в его SQLite
  через `MarketDataRepository.save_uid` / `uid_of` (SQL только в
  `database.py`). Пишут: разрешение FIGI при старте и `resolve=True`, и
  дозагрузка для контрактов прошлых дней. `uid` у `secid` не меняется; если
  провайдер вернул другой — перезапись и `UID_CHANGED` WARNING.
- **Где отдать.** `reader.get_cluster_bars` добавляет `uid = uid_of(secid)`;
  поле попадает и в `/bars`, и в поток (G-1).
- **Совместимость.** В OpenAPI `ClusterBar` получает свойство `uid`
  (`string | null`), **не** в `required`; версия `cluster-source-read`
  1.0.0 → 1.1.0. Добавление свойства не ломает потребителей, которые
  читают поля по имени; копии контракта в UI (КБ2) и эмуляторе (КБ4)
  обновляются их скриптами синхронизации. ClusterSource отдаёт `uid` всегда
  (иногда `null`), поэтому потребитель может начать требовать его со своей
  версии. Ключ бара для робота — `uid`, `secid` остаётся для людей и для
  дней, где `uid` не известен.

### SQLite `_bars.sqlite3` (через `BarsRepository`)

- `outbox` — та же схема, что в `_signals.sqlite3` (`seq`, `event_id`
  UNIQUE, `event_json`, `created_at`, `attempts`, `next_attempt_at`,
  `delivered_at`, `last_error`);
- `meta` — курсоры: `prelim:{ticker}:{tf}` — до какого `open_time` бары
  собраны для `preliminary`; `final:{ticker}:{tf}` — до какого опубликован
  `final`.

Записи и курсоры всех инструментов одного прохода пишутся одной транзакцией
(как перенос событий качества в SPEC-0008; один `fsync` на проход). Курсор
`final` ограничен только `final_horizon_days`, не окном догона: иначе бары
старше догона пропускались бы без `BARS_FINAL_EXPIRED`.

### Конфигурация

```yaml
bars:
  # … поля SPEC-0017 …
  stream:
    enabled: false            # G-9
    stream: cluster.bars
    retention_days: 7         # XTRIM MINID и чистка outbox
    instruments: []           # пусто — все инструменты config.yaml
    settle_sec: 2             # запас на доставку последних сделок бара
    catch_up_hours: 24        # догон после простоя
    final_horizon_days: 3     # дольше бар не ждёт ревизию final
```

Соединение с Redis — `signals.redis` (`host`, `port`, `db`), пароль — только
`CLUSTER_SOURCE_REDIS_PASSWORD`; `signals.enabled` для потока баров не нужен.
`bars.stream.*` не входят в правило G-6 SPEC-0017 (версия классификатора не
меняется).

### Код

- `collector.DataCollector.flushed_through` — водяной знак (термины).
- `reader.get_cluster_bars(…, closed_by=None)` — граница закрытия задаётся
  явно (поток — по водяному знаку; API — как раньше,
  `now − flush_interval_sec`); добавлено `uid`.
  `reader.get_cluster_bars_multi` — несколько таймфреймов из одного чтения
  тиков (тот же результат по каждому).
- `cluster_bars.bar_resource(row)` — объект `ClusterBar` для `/bars` и для
  поля `bar` записи (G-1); `cluster_bars.build_footprints` переписан на
  `numpy.reduceat` — результат прежний (сверено на случайных данных), сборка
  втрое быстрее.
- `bars_stream.BarStream` — фоновая задача `amain`: проход раз в 1 с
  (`preliminary`) и раз в 30 с (`final`); `signals.events.bar_event` —
  конверт.
- `signals.publisher.OutboxPublisher` — outbox → Redis для `EventPublisher`
  и `BarStream`; `database.OutboxMixin` — общие таблицы `outbox`/`meta`,
  `BarsRepository` — `_bars.sqlite3`.
- `MarketDataRepository.save_uid` / `uids`, `main.save_uids`,
  `main.save_contract_uids`; `FuturesMeta.uid`.

## Наблюдаемость

- `BARS_LATE X: N баров позже 15 с, максимум M с (tf, закрытие …)` (WARNING,
  одна строка на инструмент за проход) — G-6.
- `BARS_BUILD_FAILED X prelim|final: ошибка` (ERROR, с трассировкой, не чаще
  раза в минуту на инструмент) — G-7.
- `BARS_STREAM_FAILED: цикл упал, перезапуск` (ERROR) — G-7.
- `BARS_PUBLISH_FAILED: …; в outbox N записей` (WARNING, не чаще раза в минуту).
- `BARS_NO_SECID X закрытие: нет решения ролла на день бара` (WARNING, не
  чаще раза в минуту на инструмент) — G-2.
- `BARS_FINAL_EXPIRED X tf: N баров без final за D дн.` (WARNING) — G-3.
- `UID_CHANGED secid: старый → новый` (WARNING) — G-8.
- `BARS_STATS` (INFO, раз в сутки за прошлый UTC-день): записей
  `preliminary`/`final` по `tf`, задержка `preliminary` p50/p95/max,
  доля `NONE` и `quality` не `ok`.

## Приёмка

Тесты — `tests/test_bars_stream.py`, `tests/test_events.py`,
`tests/test_api.py`, `tests/test_collector.py`, `tests/test_config.py`.

| № | Критерий | Тест |
|---|----------|------|
| A-1 | Запись соответствует AsyncAPI; `bar` совпадает с элементом `/bars` того же окна; плоские поля = поля `bar` (G-1) | `test_bar_event_matches_asyncapi`, `test_api.py::test_stream_bar_equals_api_bar` |
| A-2 | Каждый закрытый бар каждого `tf`, включая `NONE` и `degraded`; бар без сделок — без записи; без `secid` — `BARS_NO_SECID` (G-2) | `test_every_closed_bar_published` |
| A-3 | `preliminary` после готовности, `final` после `verified_until` и по дню `FINAL`; не больше одной записи каждой ревизии; догон — только `final`; горизонт `final` — `BARS_FINAL_EXPIRED` (G-3) | `test_revisions`, `test_catch_up_final_only`, `test_final_horizon_expires` |
| A-4 | Повтор — тот же `event_id`; другая `classifier_version` — другой (G-4) | `test_bar_event_id_deterministic` |
| A-5 | Redis недоступен — записи ждут в outbox и уходят по порядку; `XTRIM MINID` по `retention_days` (G-5) | `test_bars_outbox_survives_redis_outage`, `test_bars_trim` |
| A-6 | Бар не публикуется до водяного знака; водяной знак не двигается при непустой очереди (G-6) | `test_not_before_watermark`, `test_collector.py::test_flushed_through` |
| A-7 | Ошибка сборки одного инструмента — ERROR, курсор стоит, другие публикуются; упавший цикл перезапускается (G-7) | `test_build_error_isolated`, `test_stream_loop_restarts` |
| A-8 | `uid` из сохранённого соответствия, `null` без него, в `/bars` и в потоке; `UID_CHANGED`; `uid` контрактов из справочника; схема `/bars` с `uid` (G-8) | `test_bar_uid`, `test_api.py::test_api_bars`, `test_api.py::test_stream_bar_equals_api_bar` |
| A-9 | Задержка: 56 инструментов × 3 `tf` на часовой границе собираются за ≤ 3 с на синтетических данных; `BARS_LATE` при > 15 с (G-6) | `test_hour_boundary_build_time`, `test_bars_late_logged` |
| A-10 | Выключено — нет задачи, базы `_bars.sqlite3` и клиента Redis; секция `bars.stream` с умолчаниями и ошибками (G-9) | `test_stream_disabled`, `test_config.py::test_bars_stream_config` |

## Затронутые документы

[04-configuration.md](../04-configuration.md) и
`contracts/schemas/config.schema.json` (`bars.stream`),
[03-data-model.md](../03-data-model.md) (`_bars.sqlite3`,
`instrument_uids`), [05-realtime-collection.md](../05-realtime-collection.md)
(водяной знак), [09-external-integrations.md](../09-external-integrations.md)
(`cluster.bars`, `uid` в `/bars`), [02-architecture.md](../02-architecture.md)
(компонент), `contracts/asyncapi/cluster-source-events.asyncapi.yaml`,
`contracts/openapi/cluster-source-read.openapi.yaml`, AGENTS.md.

## Открытые вопросы

Закрыты при согласовании 2026-12-10 вариантами по умолчанию (журнал решений).

- [x] **1. Изменения после `final`.** Ночью день может быть перекачан и
  получить `FINAL`; бар у API станет другим (например, `degraded` → `ok` с
  меткой), а в потоке останется прежний `final`. По умолчанию — не
  переотправлять: робот принимает решения на живых данных, история идёт
  через API. Альтернатива — третья ревизия `corrected` с новым `event_id`.
- [x] **2. Срок хранения** `cluster.bars` — 7 суток (≈ 0,3 ГБ памяти Redis).
  Хватит ли роботу на случай простоя ядра?
- [x] **3. Цель задержки** — p95 ≤ 10 с, максимум 15 с при ожидании робота
  20 с. Если нужно быстрее, следующий шаг — внеочередная запись пакета
  коллектором на закрытии бара (≈ 3 с), но это правка коллектора.
- [x] **4. Конверт.** Бар во вложенном JSON `bar` + дубли ключа плоскими
  полями (выбрано: одна схема `ClusterBar` без перевода `null` в строки
  Redis), а не все поля бара плоско, как у `cluster.events`.

## Журнал решений

- **2026-12-10** — Реализовано: `bars_stream.BarStream`, `BarsRepository`
  (`_bars.sqlite3`), `OutboxPublisher`, водяной знак `flushed_through`,
  `instrument_uids` и `uid` в `/bars` и потоке, секция `bars.stream`; 18
  тестов приёмки (`test_bars_stream.py`, `test_api.py`, `test_collector.py`,
  `test_config.py`). По ходу: (1) курсор `final` не режется окном догона —
  иначе бары старше 24 ч пропускались бы молча; (2) записи и курсоры всех
  инструментов прохода — одна транзакция outbox (было 56 `fsync` на
  проход); (3) `build_footprints` (SPEC-0017) переписан на `numpy.reduceat`:
  на синтетике 56 × 3 tf сборка 4,6 → 2,2 с, результат совпал со старой
  реализацией на 40 случайных наборах × 4 tf × 2 шага уровней.
  Замер на реальных сделках (только чтение рабочих баз, копия часа
  2026-12-10 04:00 UTC — самый загруженный час дня к моменту замера,
  36 тыс. сделок по 56 инструментам): все бары 5m/15m/1h часовой границы
  собраны за 1,27 с. С записью пакета коллектора (до 5 с) и запасом 2 с
  `preliminary` уходит через ~3–9 с после закрытия бара — в цели G-6.
  В живом Redis не проверено: поток выключен по умолчанию, включение —
  решение владелицы. «Готово» — после включения и первого дня `BARS_STATS`.

- **2026-12-10** — Согласовано владелицей без правок; открытые вопросы
  закрыты вариантами по умолчанию: (1) бар, изменённый после `final`, не
  переотправляется; (2) хранение `cluster.bars` — 7 суток; (3) цель
  задержки — p95 ≤ 10 с, максимум 15 с, внеочередная запись пакета не
  делается; (4) бар — вложенным JSON `bar` с дублями ключа плоскими полями.
  `uid` — по предложению: `instrument_uids` + необязательное поле в
  `ClusterBar` (OpenAPI 1.1.0).

- **2026-12-10** — Черновик. Бар строится из SQLite тем же
  `get_cluster_bars`, что и API, а не из разветвления тиков в памяти, как
  сигналы SPEC-0008: так поток и `/bars` не могут разойтись (SPEC-0017 G-1),
  а коллектор ничего не отдаёт потоку (G-7). Цена — запись пакета (до 5 с) в
  задержке. Канал — в том же AsyncAPI-файле, что `cluster.events`: общий
  конверт (`category = cluster_bar`) и одна копия контракта у робота. Outbox
  — отдельная база `_bars.sqlite3`: поток баров на порядок больше сигналов, и
  сбой одной базы не останавливает другую.
