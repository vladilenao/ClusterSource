# 5. Сбор тиков в реальном времени

Модули: `stream_hub.py` (`StreamHub`), `collector.py` (`DataCollector`),
`main.py` (`make_connection_factory`, `_resolve_figis`, `_resolve_stream_figi`).
Внешний контракт стрима:
[contracts/asyncapi/t-invest-market-data-stream.asyncapi.yaml](contracts/asyncapi/t-invest-market-data-stream.asyncapi.yaml).

**Одно соединение на все инструменты** ([SPEC-0009](specs/0009-single-market-data-stream.md)).
Лимит T-Invest — 16 активных stream-соединений котировок на грейдах 1–4
(у аккаунта по тарифу — 32), до 300 подписок в одном соединении. Раньше
каждый инструмент открывал своё соединение (56 при лимите 32): сервер
сбрасывал лишние (`RST_STREAM` код 8), сбор шёл по кругу с потерями.

## 5.1. Схема Producer–Consumer

```mermaid
sequenceDiagram
    autonumber
    participant F as ConnectionFactory<br/>(make_connection_factory)
    participant T as T-Invest gRPC<br/>MarketDataStream
    participant H as StreamHub
    participant P as DataCollector.deliver<br/>(продюсер, на инструмент)
    participant Q as asyncio.Queue[Tick]<br/>maxsize = 10000
    participant C as DataCollector._consumer
    participant R as MarketDataRepository

    H->>F: открыть соединение (resolve при старте / ролловере)
    F->>T: AsyncClient + FIGI всех инструментов (кэш)
    F->>T: subscribe(SubscribeTradesRequest: все FIGI, trade_source = EXCHANGE)
    F-->>H: HubConnection(stream, routes FIGI → инструмент)
    H->>P: on_stream_opened() у всех → stream_gap
    loop каждый MarketDataResponse
        T-->>H: MarketDataResponse
        alt subscribe_trades_response
            H->>H: проверить статусы (STREAM_SUBSCRIPTION_FAILED)
        else trade
            H->>P: deliver(trade) по FIGI / instrument_uid
            P->>P: небиржевая → отбросить (DEALER_TRADE_DROPPED)
            P->>P: _to_dto → Tick
            P->>Q: put(tick) (блокируется при заполненной очереди)
        else ping
            H->>H: пропустить
        end
    end
    loop пока running или очередь не пуста
        C->>Q: get() до дедлайна
        C->>R: to_thread(insert_ticks(batch)) — одна транзакция
        C->>R: to_thread(mark_days_for_refresh(...))
    end
```

Продюсер никогда не обращается к хранилищу (инвариант A2): и тики, и
отметки дней сохраняет консьюмер.

## 5.2. Открытие соединения и резолюция инструментов

Фабрика `make_connection_factory(config)` при каждом открытии:

1. Создаёт `AsyncClient(token)`.
2. При первом открытии пишет в лог лимит из тарифа: `Лимит stream-соединений котировок: N (открыто сейчас: M)`.
3. Если запрошена резолюция (старт, ролловер) или кэш пуст — разрешает FIGI
   всех инструментов (`_resolve_figis`): справочник фьючерсов запрашивается
   **один раз** на все, акции — `find_instrument` по каждой. Ненайденные
   инструменты (`InstrumentNotFound`) пропускаются с предупреждением.
4. Открывает `AsyncMarketDataStreamManager` и отправляет **одну** подписку со
   всеми FIGI (`build_trades_subscription`, `trade_source = TRADE_SOURCE_EXCHANGE`,
   [SPEC-0002](specs/0002-exchange-only-trades.md)). Больше 300 инструментов — ошибка конфигурации.
5. Возвращает `HubConnection(stream, routes, teardown, not_found)`;
   `teardown` вызывает `stream.stop()` и закрывает клиент.

При ошибке на шагах 2–4 клиент закрывается, исключение передаётся в
`StreamHub`. Резолюция FIGI при обычном переподключении не повторяется
(SPEC-0009 G-4).

| `type` | Источник FIGI | Правило выбора | Если не найден |
|--------|---------------|----------------|----------------|
| `share` | `instruments.find_instrument(query=id, instrument_kind=INSTRUMENT_TYPE_SHARE)` | Точное совпадение `ticker == id`; среди совпадений приоритет `class_code` `TQBR`, затем `SPBXM`, иначе первое совпадение | пропуск с предупреждением |
| `futures_contract` | справочник `instruments.futures(INSTRUMENT_STATUS_BASE)` | Первый с `ticker == id` | пропуск с предупреждением |
| `continuous_futures` | тот же справочник | Контракт решения ролла на сегодня (`active_contract`, [SPEC-0014](specs/0014-roll-by-volume-and-contracts.md)); нет решения — принимается здесь `roll.ensure_decisions` только по локальным данным (лента ISS, кэш итогов), без сети; без хранилища — `config.nearest_contract` (SPEC-0013) | пропуск с предупреждением |

Шаблон тикера контракта (`Instrument.is_contract_ticker`):
`^{id}[FGHJKMNQUVXZ]\d{1,2}$` — буква месяца экспирации MOEX и одна-две
цифры года. Для `Si` подходят `SiZ6`, `SiH27`, не подходят `SRZ6`, `SILV`.

Активный контракт выбирается при резолюции. Чтобы перейти на новый контракт
после экспирации, ночное обслуживание вызывает
`StreamHub.request_reconnect(resolve=True)` (см. 5.7).

**Хранилища контрактов ([SPEC-0014](specs/0014-roll-by-volume-and-contracts.md)).**
Для каждого непрерывного фьючерса собираются ещё N ближайших контрактов
(`futures_contracts`, у актива — `contracts`) — инструменты типа
`futures_contract`, порождённые `contracts.contract_storages` при запуске и в
ночном обслуживании (`StreamHub.set_collectors`). FIGI активного контракта —
у непрерывного и у хранилища контракта: фабрика соединения не подписывает его
дважды, а записывает хранилище в `HubConnection.mirrors`, и хаб доставляет
сделку, ОИ и торговый статус в оба. У неактивного контракта `stream_silence`
не считается (часы без сделок — норма, G-5).

Справочник фьючерсов при запуске ждётся не дольше 20 с
(`STORAGES_TIMEOUT_SEC`). Не ответил — стрим открывается без хранилищ, WARNING
`CONTRACT_WINDOW_RETRY`, и определение повторяется в фоне раз в 10 мин
(`STORAGES_RETRY_SEC`) до успеха ([SPEC-0019](specs/0019-contract-bars.md)
G-8); успех подключает коллекторы хранилищ к хабу
(`request_reconnect(resolve=True)` — их FIGI в подписку), к API и к потоку
`cluster.bars` (`CONTRACT_WINDOW`).

## 5.3. Обработка кадров стрима

| Входной объект | Условие | Действие |
|----------------|---------|----------|
| любой кадр | хаб остановлен или запрошено переподключение | выйти из цикла чтения |
| `subscribe_trades_response` | — | лог `Подписка на сделки подтверждена: N из M`; неуспешный статус → ERROR `STREAM_SUBSCRIPTION_FAILED X (FIGI): статус …` и `stream_gap` у инструмента |
| `trade` | FIGI или `instrument_uid` есть в маршрутах | `DataCollector.deliver(trade)` своего инструмента |
| `trade` | маршрута нет | пропустить; WARNING `Сделка по неподписанному инструменту X` один раз на FIGI |
| ping и прочие кадры | — | пропустить |

В `DataCollector.deliver`:

| Условие | Действие |
|---------|----------|
| `trade.trade_source` явно небиржевой (`DEALER`, `ALL`, …) | отбросить; `dealer_trades_dropped += 1`; WARNING `DEALER_TRADE_DROPPED` на первой и каждой 1000-й (SPEC-0002 G-3) |
| источник `EXCHANGE` или не указан | `_to_dto` → `Tick`, проверка разрыва `trade_id`, `put` в очередь |

## 5.4. Маппинг сделки на `Tick` (`_to_dto`)

| Поле `Tick` | `t-tech-investments` `Trade` | Легаси `tinkoff-investments` | Правило |
|-------------|------------------------------|------------------------------|---------|
| `ticker` | — | — | `instrument.storage_name` (не `Trade.ticker`) |
| `timestamp` | `time: datetime` | `timestamp.seconds`, `timestamp.nanos` | Приоритет у `timestamp`; naive → UTC; `nanos // 1000` → микросекунды; если нет ни одного поля — `datetime.now(UTC)` |
| `price` | `price: Quotation{units, nano}` | `price: float` | `units + nano / 1e9`, иначе `float(price)` |
| `volume` | `quantity: int64` | `quantity` | `int(quantity)`, по умолчанию 0 |
| `direction` | `direction: TradeDirection` | `direction` | `config.parse_direction`, см. таблицу ниже |
| `trade_id` | — (поля нет) | `trade_id` / `tradeId` | Если пусто — `s{YYYYmmddHHMMSSffffff}` от `timestamp` |

Поля `Trade.figi`, `instrument_uid`, `trade_source`, `class_code`, `ticker`
не сохраняются. `trade_source` используется только для отбора (5.3):
источник разбирает `config.parse_trade_source` — `1`/`EXCHANGE`/`TRADE_SOURCE_EXCHANGE`
и неуказанный источник принимаются, любое другое явное значение отбрасывается.

Маппинг направления (`parse_direction`, без учёта регистра; для `IntEnum`
SDK используется числовое значение):

| Исходное значение | `Tick.direction` |
|-------------------|------------------|
| `1`, `BUY`, `TRADE_DIRECTION_BUY` | `BUY` |
| `2`, `SELL`, `TRADE_DIRECTION_SELL` | `SELL` |
| `0` / `TRADE_DIRECTION_UNSPECIFIED`, пусто, любое другое | `UNKNOWN` |

## 5.5. Консьюмер: пакетная запись

```mermaid
flowchart TD
    S([цикл: running или очередь не пуста]) --> G["get() с таймаутом до дедлайна<br/>(дедлайн прошёл → get_nowait)"]
    G -->|тик получен| B[добавить в buffer]
    G -->|таймаут / пусто| CHK
    B --> CHK{"len(buffer) ≥ batch_size<br/>ИЛИ дедлайн наступил?"}
    CHK -->|да| W["_flush: insert_ticks(buffer) — одна транзакция<br/>+ сохранить отметки дней"]
    W --> D["buffer.clear()<br/>дедлайн = сейчас + flush_interval_sec"]
    D --> S
    CHK -->|нет| S
    S -->|выход| FIN["финальный _flush"]
```

| Параметр | Семантика |
|----------|-----------|
| `batch_size` | Запись сразу при накоплении N тиков |
| `flush_interval_sec` | Запись не реже одного раза за интервал; тики видны читателям с задержкой до интервала |

**Водяной знак записи** (`DataCollector.flushed_through`, SPEC-0018 G-6) —
момент начала последней успешной записи пакета, начатой при пустой очереди:
всё, что стрим доставил раньше, уже в SQLite. Ошибка записи или непустая
очередь (отставание) его не двигают. По нему поток `cluster.bars` решает,
что бар готов к `preliminary` (5.12).

Ошибка записи пакета логируется (`Ошибка флаша консьюмера`), пакет
отбрасывается. Ошибка записи отметок логируется, отметки возвращаются в
память и сохраняются при следующей записи. Остановку консьюмер замечает
не позже чем через `flush_interval_sec` ([L-07](12-known-issues.md#l-07)).

## 5.6. Контроль полноты дня

Коллектор отмечает день текущих суток для перекачки из официального архива
(механизм перекачки — [6.3](06-history-backfill.md#63-отметки-для-перекачки)):

| Причина | Событие | Почему день неполон |
|---------|---------|---------------------|
| `stream_gap` | Соединение открыто (старт, переподключение) — у всех инструментов; подписка инструмента не подтверждена | Сделки до открытия и во время разрыва не получены |

Полноту внутри дня проверяет сверка с лентой Мосбиржи (5.9); числовая
проверка разрыва `trade_id` (`COMPROMISED`) удалена (SPEC-0005 G-4).
Повторная отметка дня не меняет первую причину.

## 5.7. Переподключение

```mermaid
stateDiagram-v2
    [*] --> Opening
    Opening --> Streaming: фабрика вернула HubConnection,<br/>stream_gap у всех инструментов
    Opening --> Backoff: ошибка фабрики (FIGI будут разрешены заново)
    Streaming --> Backoff: ошибка стрима / закрыт сервером (teardown)
    Streaming --> Opening: запрошено переподключение (teardown, без паузы)
    Backoff --> Opening: sleep(delay)
    Streaming --> Stopped: shutdown / отмена (teardown)
    Backoff --> Stopped: отмена во время паузы
    Stopped --> [*]
```

Задержка перед повтором: `delay = min(max(delay · 2, 2), 60)`, то есть
2 → 4 → 8 → 16 → 32 → 60 → 60 с. Если соединение проработало не меньше
`STABLE_STREAM_SEC`, задержка перед расчётом сбрасывается в 0, и следующая
пауза равна 2 с.

`StreamHub.request_reconnect(resolve=...)` выставляет флаг; цикл чтения
выходит на следующем кадре стрима (сделка или ping сервера,
[L-08](12-known-issues.md#l-08)), соединение закрывается и сразу открывается
заново; при `resolve=True` FIGI разрешаются заново (ролловер).

Коллекторы останавливаются отдельно: `amain` сначала останавливает хаб, затем
отменяет задачи `DataCollector.run()`, и каждый консьюмер дописывает свою
очередь (не дольше `CONSUMER_DRAIN_TIMEOUT`).

| Константа | Значение | Назначение |
|-----------|----------|------------|
| `RETRY_BASE` | 2,0 с | Минимальная пауза перед повтором |
| `MAX_RETRY_DELAY` | 60,0 с | Потолок экспоненциальной задержки |
| `STABLE_STREAM_SEC` | 60,0 с | Время жизни соединения, после которого задержка сбрасывается |
| `MAX_SUBSCRIPTIONS_PER_STREAM` | 300 | Лимит подписок одного соединения T-Invest |
| `Queue(maxsize)` | 10 000 | Обратное давление на продюсера (общий стрим ждёт заполненную очередь) |
| `CONSUMER_DRAIN_TIMEOUT` | 30 с | Предел дренажа очереди при остановке |

## 5.8. Детекторы деградации (SPEC-0004)

Модуль `quality.py` (`InstrumentQuality`); детекторы — в `StreamHub`
(уровень соединения, сторож раз в `WATCHDOG_SEC` = 5 с) и в `DataCollector`
(уровень инструмента). Спецификация: [SPEC-0004](specs/0004-degradation-detectors.md).

- **Условие** — длящаяся проблема: пока активно, инструмент `DEGRADED`, и
  каждая минута от начала до конца помечается причиной.
- **Разовая отметка** — одна минута, без смены состояния.
- Переходы `OK` ↔ `DEGRADED` пишутся в журнал `quality_events` и в лог
  (`DATA_DEGRADED X: причины`, `DATA_RESTORED X`). Отметки и переходы
  копятся в памяти и сохраняются консьюмером (инвариант A2).

| Причина | Вид | Условие |
|---------|-----|---------|
| `stream_gap` | условие | От старта процесса (с последней сохранённой сделки, не раньше начала суток UTC) или обрыва (с последнего кадра) до подтверждения подписки инструмента или его первой сделки |
| `subscription_failed` | условие | Подписка инструмента не подтверждена (до следующего открытия соединения) |
| `stream_silence` | условие | Статус `NORMAL_TRADING`, момент внутри торговой сессии по расписанию дня (`Regimes.session`, SPEC-0012), а сделок нет дольше порога: 20 × p95 интервалов между последними 200 сделками, в пределах [60, 900] с (меньше 20 интервалов — 900 с). Отсчёт — от последней сделки, перехода в `NORMAL_TRADING`, подтверждения подписки или начала сессии, что позже. Конец — первая сделка или выход из сессии (после конца торгов, клиринг, аукцион: T-Invest может держать `NORMAL_TRADING` до утра). Нет расписания на день — только по статусу (SPEC-0004 G-5) |
| `latency` | условие | Медиана `получено − время сделки` за 30 с > 5 с; конец — < 3 с. Для всех инструментов |
| `backlog` | условие | Очередь ≥ 5 000; конец — ≤ 1 000 |
| `write_failure` | условие + минуты пакета | Ошибка записи пакета; до следующей успешной записи |
| `unknown_direction` | разовая | В закрывшейся минуте при `NORMAL_TRADING` ≥ 20 сделок и > 50% без стороны |
| `contract_roll` | разовая | У непрерывного фьючерса сменился FIGI при переподключении |
| `dealer_leak` | разовая | Небиржевая сделка вопреки фильтру |

Торговые статусы приходят в том же соединении: после подписки
`SubscribeInfoRequest` сервер сразу присылает текущий статус каждого
инструмента (лог `Подписка на торговые статусы подтверждена: N из M`).

Сторож также переподключает соединение, если при идущих торгах от сервера
не было ни одного кадра `DEAD_STREAM_SEC` = 180 с (лог `Стрим сделок мёртв`).

## 5.9. Сверка с лентой Мосбиржи и дозаливка (SPEC-0005)

Модуль `reconcile.py` (`Reconciler`, `reconcile_minute`), фоновая задача
`amain` (при `iss.enabled`). Раз в 60 с для каждого инструмента сверяются
целые минуты от курсора (`meta.recon_verified_until`; первый запуск — с
первой сделки текущей ленты ISS) до границы: последняя сделка ленты рынка −
2 с, но не позже «сейчас − 16 мин». Пока у инструмента активно `backlog` или
`write_failure`, сверка ждёт.

Сопоставление: акции — `SECID = id`, режим `TQBR`; фьючерсы — тикер
активного контракта из резолюции хаба (`StreamHub.tickers`), режим `RFUD`.

Посекундно сравниваются мультимножества (цена до 1e-6, количество, сторона):

| Случай | Действие | Вердикт минуты |
|--------|----------|----------------|
| Совпало | Сделкам стрима проставляется `exchange_trade_no` | `VERIFIED` |
| Наши сделки — подмножество биржевых | Секунда заменяется сделками ISS (`origin = iss`, `trade_id = x{TRADENO}`, время — начало секунды) | `REPAIRED` |
| У нас есть сделка, которой нет у ISS | Ничего (`extra_trades`) | `GAP` |
| У ISS пусто при наших сделках | Ничего (`iss_empty`) | `GAP` |
| Расходится только сторона | Ничего, ERROR `ISS_DIRECTION_MISMATCH` | `GAP` |

Каждая минута применяется одной транзакцией (номера, замена, вердикт,
курсор). Дни с Parquet-файлом не трогаются. Лог: `RECONCILE X: минут N
(VERIFIED a, REPAIRED b, GAP c), дозалито K сделок, до T`.

Числовая проверка пропусков `trade_id` (`COMPROMISED`) удалена: на фондовом
рынке номера общие для всех бумаг, на FORTS не монотонны.

## 5.10. Открытый интерес (SPEC-0007)

Подписка на сделки запрашивает `with_open_interest = true`: по фьючерсам
сервер присылает сообщение `open_interest` **при каждом изменении** ОИ (на
2026-10-13: около 30% сделок). В сообщении только `instrument_uid`, поэтому
фабрика соединения передаёт хабу маршруты `uid → инструмент`
(`HubConnection.uids`). Хаб отдаёт сообщение `DataCollector.deliver_open_interest`
— только в память; консьюмер пишет ряд в таблицу `open_interest` при каждой
пакетной записи (A2). Ряд хранится 7 дней.

ОИ Мосбиржи считает позиции обеих сторон: изменение ОИ сделкой кратно 2
(`+2 × количество` — обе стороны открыли, `−2 × количество` — закрыли,
`0` — передача). Поток ОИ по ленте ISS — `reader.get_oi_flow`
([8.3.1](08-footprint-reader.md#831-качество-данных-spec-0004)).

## 5.11. Разветвление потока для сигналов (SPEC-0008)

При `signals.enabled` продюсер `DataCollector.deliver` после фильтров и
детекторов качества отдаёт тик в `SignalEngine.feed` (`tick_listener`) —
`put_nowait` в очередь на 100 000 тиков. Сбор никогда не ждёт детекторов
(G-2): при переполнении тик для детекторов теряется, сигналы инструмента
приостанавливаются на минуту потери и следующую (`SIGNALS_PAUSED`), окна,
задевающие паузу, отсеиваются как `signals_paused`. Ошибка детектора или
записи сигнала (например, переполнен диск) не останавливает движок: на
инструмент ставится такая же пауза с ERROR `SIGNAL_ENGINE_ERROR`, упавший
цикл детекторов перезапускается (`SIGNAL_ENGINE_FAILED`, G-8). Детекторы и проверка —
[SPEC-0008](specs/0008-volume-signals.md); доставка роботу — Redis Stream
`cluster.events` ([AsyncAPI](contracts/asyncapi/cluster-source-events.asyncapi.yaml)).

## 5.12. Поток кластерных баров (SPEC-0018)

При `bars.stream.enabled` фоновая задача `bars_stream.BarStream` раз в
секунду строит закрытые бары таймфреймов `bars.timeframes` тем же
`reader.get_cluster_bars_multi`, что и `/api/v1/bars`, и кладёт записи в
outbox `_bars.sqlite3`; отправка — `XADD cluster.bars`
([AsyncAPI](contracts/asyncapi/cluster-source-events.asyncapi.yaml), канал
`clusterBars`). Коллектор ничего не отдаёт потоку: задача только читает
SQLite (WAL), поэтому её ошибки и недоступный Redis сбор не задерживают
(G-7).

| Ревизия | Когда публикуется |
|---------|-------------------|
| `preliminary` | `flushed_through` коллектора ≥ закрытие бара + `settle_sec` (2 с); цель — ≤ 10 с после закрытия (p95), не позже 15 с (`BARS_LATE`) |
| `final` | раз в 30 с: `open_time + tf ≤ verified_until` (сверка SPEC-0005, ~17–18 мин) или день `FINAL` |

Бар, уже `final` к первой сборке (догон после простоя), получает только
`final`. Первый запуск ставит курсоры на текущий бар — история не
переигрывается. Замер 2026-12-10: 56 инструментов × 5m/15m/1h на часовой
границе — 1,3 с на реальных сделках самого загруженного часа дня, 2,2 с на
синтетике втрое плотнее.

Логи: `BARS_LATE`, `BARS_BUILD_FAILED` (ERROR), `BARS_STREAM_FAILED` (ERROR,
перезапуск цикла), `BARS_PUBLISH_FAILED`, `BARS_NO_SECID`,
`BARS_FINAL_EXPIRED`, `UID_CHANGED`, раз в сутки `BARS_STATS`.

