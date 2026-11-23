# SPEC-0016: REST API только для чтения

**Статус:** В работе · согласовано 2026-11-23 · **Обновлено:** 2026-11-23 · **Зависит от:** SPEC-0001, 0004, 0005, 0006, 0008, 0014

## Зачем

Владелец продукта делает раздел «Кластеры» в UI торгового робота (отдельный
репозиторий `UI`: React + Ant Design + lightweight-charts; Python-сервер UI
проксирует запросы к локальным API и сам подставляет ключ — браузер ключа не
знает). 2026-11-23 выбран MVP A + B
([макеты](https://claude.ai/artifact/7ux82qaeEJnvdKAZBrkVNS)):

- **A** — лента событий ClusterSource с итогом проверки и полоска здоровья
  данных по инструментам;
- **B** — по клику на событие свечной график с метками и footprint
  выбранного бара.

Сейчас у ClusterSource нет HTTP-интерфейса, только Redis Stream
`cluster.events` (SPEC-0008). Для UI его мало: в нём нет выборки по периоду
и инструменту, нет отсеянных сигналов (`SUPPRESSED` не публикуются), нет
текущего состояния, свечей и footprint. Вердикт clusters-v1 по сигналам
стратегий считает сам робот (`GET /api/v1/clusters/report`), поэтому от
ClusterSource нужны только его собственные данные: события, качество данных,
свечи и footprint.

Путь запроса: браузер → сервер UI (`/clusters/*`, ставит ключ) → API
ClusterSource на `127.0.0.1`.

### Замеры 2026-11-23

Живые данные, `.venv` прода, чтение параллельно с работающим сбором (WAL).
Горячий день — 20.11 (будний, ещё в SQLite и уже в Parquet), холодный —
10.11 (только Parquet).

| Инструмент | Тиков (гор. / хол. день) | SQLite, день | Parquet, день | `get_cluster_data` день, 5m (гор. / хол.) | footprint 1 ч, гор. | Parquet, 8 дней |
|------------|-----------|------|------|------|------|------|
| SBER | 181 913 / 109 855 | 1 011 мс | 32 мс | 2 071 / 70 мс | 189 мс | 172 мс |
| VKCO | 104 972 / 83 640 | 523 мс | 27 мс | 1 085 / 72 мс | 120 мс | 401 мс |
| Si_CONTINUOUS | 257 245 / 182 383 | 1 856 мс | 36 мс | 2 572 / 92 мс | 187 мс | 180 мс |
| CR_CONTINUOUS | 279 620 / 190 245 | 2 228 мс | 41 мс | 3 158 / 98 мс | 257 мс | 279 мс |
| MSNG | 9 181 / 2 428 | 58 мс | 11 мс | 135 / 21 мс | 41 мс | 48 мс |

- Чтение SQLite стоит ~5,5–8 мкс на тик (разбор ISO-строк), Parquet —
  ~0,2–0,3 мкс: в 25–50 раз дешевле.
- `get_cluster_data` за день, у которого уже есть Parquet, всё равно читает
  горячие строки и потом выбрасывает их (`reader.py:68–71`): горячий день
  стоит 2,1–3,2 с вместо 0,07–0,1 с. Если читать SQLite только за дни без
  Parquet, дорогим остаётся один сегодняшний день.
- Свечи 1m из уже прочитанных тиков дня — 9–40 мс (`resample().ohlc()`).
- Цикл событий во время чтения горячего дня CR_CONTINUOUS в
  `asyncio.to_thread`: задержка шага цикла p50 1 мс, p99 88 мс, максимум
  179 мс; три чтения параллельно выполняются последовательно (5,8 с против
  2,0 с), максимум 194 мс. Порог детектора `latency` — медиана 5 с за 30 с
  (SPEC-0004), так что сбор такие паузы не замечает. Но и параллелить тяжёлые
  чтения бессмысленно: GIL всё равно выстраивает их в очередь.
- Лёгкие чтения на 56 инструментах: `get_data_state` + `get_baseline_days` +
  время последней сделки — 425 мс; качество за сутки (`get_data_state`,
  `get_degraded_minutes`, `get_minute_verdicts`, `get_verified_until`) —
  608 мс; вердикты минут за 7 дней — 2 217 мс.
- `reader.get_signals` (все инструменты): сутки — 248 строк за 10 мс,
  7 дней — 3 749 строк за 87 мс. Таблица `signals` хранит 90 дней
  (61 767 строк).

## Делаем / Не делаем

**Делаем:**
- HTTP-сервер на `aiohttp.web` внутри процесса сбора (`amain`), только
  `GET`, только `127.0.0.1`, по ключу;
- этап A: `/api/v1/instruments`, `/api/v1/events`, `/api/v1/quality`;
- этап B: `/api/v1/candles`, `/api/v1/footprint`;
- корень `/api/v1` со ссылками и контракт `docs/contracts/openapi/cluster-source-read.openapi.yaml`;
- новые функции чтения в `reader.py` и методы репозиториев — весь SQL
  остаётся в `database.py` (инвариант A1);
- `get_cluster_data` перестаёт читать SQLite за дни, у которых есть Parquet
  (результат тот же, см. «Замеры»).

**Не делаем:**
- записи и команды: никаких `POST`/`PUT`/`DELETE`, перекачки, сброса норм;
- вердикт clusters-v1 и статистику по сделкам робота — это робот;
- push-доставку (WebSocket, SSE): UI опрашивает API, события в реальном
  времени — по-прежнему `cluster.events`;
- CORS: браузер к API не ходит, только сервер UI;
- TLS: только loopback;
- дневные свечи, ОИ, ленту ISS, хранилища контрактов SPEC-0014 (`SiH7`, …) —
  после MVP, если понадобятся;
- кэш свечей и footprint: по замерам после исправления чтения горячего дня
  не нужен; вернуться, если `API_SLOW` станет частым.

## Гарантии

- **G-1. Только чтение.** API НЕ ДОЛЖЕН изменять хранилища: обработчики
  вызывают только функции `reader` и читающие методы репозиториев, без
  сырого SQL (инвариант A1). Методы, кроме `GET`/`HEAD`, — `405`. Базу
  инструмента или сигналов, которой ещё нет, API НЕ ДОЛЖЕН создавать —
  отвечает пустыми данными и `UNKNOWN`.
- **G-2. Сбор важнее API.** Блокирующие чтения ДОЛЖНЫ выполняться в
  `asyncio.to_thread`, не в цикле событий. Тяжёлые чтения (свечи, footprint)
  — не больше одного одновременно, остальные запросы — не больше двух;
  окна запросов ограничены (таблица «Ограничения окна»). Сервер стартует
  после коллекторов и хаба, а ошибка или падение сервера НЕ ДОЛЖНЫ
  останавливать или задерживать сбор.
- **G-3. Качество рядом с данными.** Каждый ответ с рыночными данными
  (свечи, footprint) ДОЛЖЕН нести качество своего окна: минуты `DEGRADED` с
  причинами (SPEC-0004), минуты `GAP` / `REPAIRED` (SPEC-0005), момент
  `verified_until` и статус дней окна (SPEC-0006). Непроверенные данные не
  выдаются за проверенные (SPEC-0001).
- **G-4. Итог сигнала — как в хранилище.** `/events` ДОЛЖЕН отдавать
  статус, `outcome` и `reason` ровно как в `signals` (`_signals.sqlite3`), а
  поля сигнала — из сохранённого события без изменений (схема AsyncAPI
  `cluster-source-events`). API НЕ ДОЛЖЕН сам пересчитывать или выводить
  итог.
- **G-5. Доступ только по ключу и только локально.** Сервер ДОЛЖЕН слушать
  только `127.0.0.1`, отвечать `401` без верного `Authorization: Bearer
  <ключ>` (сравнение `hmac.compare_digest`) и `421` при `Host` не
  loopback. Без ключа в окружении сервер НЕ ДОЛЖЕН запускаться (сбор
  работает, в логе предупреждение). Ключ НЕ ДОЛЖЕН попадать в лог, ответы,
  тексты ошибок и репозиторий; в тестах — только фиктивные значения.
- **G-6. Те же тики, что у робота.** Свечи и footprint ДОЛЖНЫ строиться по
  правилам `get_cluster_data`: Parquet дня важнее SQLite, строки не
  схлопываются. Для одного окна объём свечи = Σ(`buy_volume` +
  `sell_volume`) уровней footprint + `unknown_volume`.

## API

### Общее

- База — `http://127.0.0.1:{port}/api/v1`. Время — UTC, ISO 8601 с `Z`;
  окно `[from, to)`. UI сам переводит время в МСК.
- `instrument` — ключ хранения, как поле `ticker` в `cluster.events`
  (`SBER`, `Si_CONTINUOUS`). `secid` — тикер биржи (`SiZ6`), у непрерывного
  фьючерса меняется при ролле, поэтому ключом не служит.
- Ответы — `application/hal+json` в стиле робота: поля ресурса и `_links`
  (`self`, `next`, `previous`, связанные ресурсы); коллекции — именованными
  массивами (`instruments`, `events`, `candles`), без `_embedded`.
- Ошибки — `application/problem+json` (RFC 9457) с полем `code`:

  | HTTP | `code` | Когда |
  |------|--------|-------|
  | 400 | `BAD_PARAMS` | не разобран параметр, `from ≥ to`, неизвестный `tf`/`type`/`status` |
  | 400 | `WINDOW_TOO_LARGE` | окно больше лимита; в `detail` — лимит |
  | 401 | `UNAUTHORIZED` | нет ключа или ключ неверный (без подробностей) |
  | 404 | `UNKNOWN_INSTRUMENT` | инструмента нет в `config.yaml` |
  | 421 | `BAD_HOST` | `Host` не `127.0.0.1` / `localhost` / `[::1]` |
  | 503 | `BUSY` | тяжёлое чтение ждало слота дольше 10 с; заголовок `Retry-After: 2` |
  | 500 | `INTERNAL` | ошибка обработчика; без трассировки и путей |

- `GET /api/v1` — корень: `version` API и `_links` на все ресурсы;
  `GET /openapi.yaml` — контракт.

### `GET /api/v1/instruments` (этап A)

Инструменты `config.yaml` (без хранилищ контрактов SPEC-0014). Источники:
`config.instruments`, `contracts.decided_ticker` / `repo.active_contract`
(SPEC-0014), `reader.get_data_state`, `reader.get_baseline_days` +
`reader.baseline_quality`, `reader.get_verified_until`, `repo.last_tick_time`,
состояние детекторов — новый читающий метод `SignalEngine.detector_status(name)`
(нормы живут в памяти движка).

```json
{
  "generated_at": "2026-11-23T12:00:00.000000Z",
  "instruments": [
    {
      "instrument": "Si_CONTINUOUS",
      "id": "Si",
      "type": "continuous_futures",
      "tick_size": 1.0,
      "lot_size": 1,
      "secid": "SiZ6",
      "contract": {"day": "2026-11-23", "reason": "nearest"},
      "data_state": {"state": "OK", "reasons": [], "since": "2026-11-23T04:00:58.734961Z"},
      "last_trade_at": "2026-11-23T11:59:58.120000Z",
      "verified_until": "2026-11-23T11:41:00.000000Z",
      "baseline": {"days": 20, "final": 20, "archive": 0, "quality": "pure", "min_days": 5},
      "detectors": {"enabled": true, "reason": null},
      "_links": {
        "events": {"href": "/api/v1/events?instrument=Si_CONTINUOUS"},
        "quality": {"href": "/api/v1/quality?instrument=Si_CONTINUOUS"},
        "candles": {"href": "/api/v1/candles?instrument=Si_CONTINUOUS&tf=5m"}
      }
    }
  ],
  "_links": {"self": {"href": "/api/v1/instruments"}}
}
```

- `contract` — только у непрерывных фьючерсов: решение ролла на сегодня;
  `reason` — `nearest` / `last_day` / `volume` (SPEC-0014).
- `data_state.state` — `OK` / `DEGRADED` / `UNKNOWN` (до первого перехода).
- `detectors.reason`: `signals_disabled` (`signals.enabled: false`),
  `norms_pending` (нормы ещё не считались — до стартового обслуживания),
  `baseline_short` (в окне меньше `baseline_min_days`, SPEC-0008 G-6),
  `norms_failed` (ошибка расчёта норм), `null` — включены.
- `baseline` меняется только после ночного обслуживания: блок кэшируется
  до следующего пересчёта норм (`ApiServer.invalidate_baseline` в `nightly`);
  живой замер — 0,41 с первый ответ, 0,17 с следующие (56 инструментов).

### `GET /api/v1/events` (этап A)

Сигналы из `_signals.sqlite3` с итогом проверки, новые сверху.

| Параметр | По умолчанию | Значения |
|----------|--------------|----------|
| `from`, `to` | последние 24 ч | окно по `window_to` (как `reader.get_signals`), ≤ 31 день |
| `instrument` | все | повторяемый |
| `secid` | — | фильтр по `secid` события (например, один контракт) |
| `type` | все | повторяемый: `large_aggressor`, `volume_spike`, `stacked_imbalance`, `absorption` |
| `status` | все | повторяемый: `pending`, `confirmed`, `revoked`, `suppressed` |
| `limit` | 200 | 1…1000 |
| `cursor` | — | непрозрачный курсор из `_links.next` |

```json
{
  "window": {"from": "2026-11-20T00:00:00.000000Z", "to": "2026-11-21T00:00:00.000000Z"},
  "counts": {
    "pending": 0, "confirmed": 913,
    "revoked": {"verification_unavailable": 3},
    "suppressed": {"degraded": 1, "degraded_minute": 6}
  },
  "events": [
    {
      "signal_id": "52a5664a…",
      "instrument": "PLZL",
      "secid": "PLZL",
      "type": "large_aggressor",
      "class": "fast",
      "direction": "long",
      "timeframe": "tick",
      "timestamp": "2026-11-20T04:01:29.339026Z",
      "window": {"from": "2026-11-20T04:01:00.000000Z", "to": "2026-11-20T04:02:00.000000Z"},
      "emitted_at": "2026-11-20T04:01:29.512000Z",
      "verify_deadline": "2026-11-20T04:22:00.000000Z",
      "status": "CONFIRMED",
      "outcome": "VERIFIED",
      "reason": null,
      "resolved_at": "2026-11-20T04:18:30.000000Z",
      "baseline_quality": "pure",
      "baseline_days": {"final": 20, "archive": 0},
      "payload": {"side": "BUY", "size": 23271065.0, "size_unit": "rub", "threshold": 19741179.47,
                  "percentile": 99.97, "budget_factor": 1.5769, "regime": "morning", "trades": 100},
      "_links": {
        "candles": {"href": "/api/v1/candles?instrument=PLZL&tf=1m&from=…&to=…"},
        "footprint": {"href": "/api/v1/footprint?instrument=PLZL&from=2026-11-20T04:01:00Z&minutes=1"}
      }
    }
  ],
  "_links": {"self": {"href": "…"}, "next": {"href": "/api/v1/events?…&cursor=…"}}
}
```

- Статусы и причины — как в SPEC-0001/0008: `CONFIRMED` (`outcome`
  `VERIFIED` / `REPAIRED`), `REVOKED` (`reason` `gap`,
  `repaired_changed_result`, `extra_trades`, `verification_unavailable`),
  `PENDING` (ждёт итога до `verify_deadline`), `SUPPRESSED` (`reason`
  `degraded`, `degraded_minute`, `signals_paused`; роботу не публиковался).
- `counts` — по всему окну с фильтрами, не по странице.
- Пагинация — по ключу (`window_to`, `signal_id`) по убыванию: новые события
  не сдвигают страницы. Курсор — base64 от этой пары.
- Нужен метод `SignalRepository.query_signals(start, end, tickers, types,
  statuses, before, limit)` с фильтрами в SQL (индекс `idx_signals_window`
  уже есть) и `reader.query_signals` над ним.

### `GET /api/v1/quality` (этап A)

Интервалы и минуты деградации для полоски здоровья.

| Параметр | По умолчанию | Значения |
|----------|--------------|----------|
| `from`, `to` | начало суток МСК — сейчас | ≤ 7 дней |
| `instrument` | все | повторяемый |

```json
{
  "window": {"from": "2026-11-22T21:00:00Z", "to": "2026-11-23T12:00:00Z"},
  "instruments": [
    {
      "instrument": "SBER",
      "state": {"state": "OK", "reasons": [], "since": "2026-11-23T04:00:58.734961Z"},
      "intervals": [
        {"from": "2026-11-23T03:59:40Z", "to": "2026-11-23T04:00:58.734961Z", "reasons": ["stream_gap"]}
      ],
      "marked": [
        {"from": "2026-11-23T03:59:00Z", "to": "2026-11-23T04:01:00Z", "reasons": ["stream_gap"]}
      ],
      "verdicts": {
        "verified_until": "2026-11-23T11:41:00Z",
        "gap": [{"from": "2026-11-23T07:12:00Z", "to": "2026-11-23T07:13:00Z"}],
        "repaired": []
      }
    }
  ],
  "_links": {"self": {"href": "…"}}
}
```

- `intervals` — из `quality_events`: от перехода в `DEGRADED` до следующего
  `OK` (`to: null` — активно сейчас); состояние на `from` берётся по
  последнему переходу до окна. Нужен метод
  `MarketDataRepository.quality_events_between(start, end)` (с одной строкой
  до `start`).
- `marked` — из `degraded_minutes` (`reader.get_degraded_minutes`): соседние
  минуты с одинаковыми причинами склеены в отрезки. Сюда попадают и разовые
  отметки (`unknown_direction`, `contract_roll`, `dealer_leak`), которые
  состояние не меняют.
- `verdicts` — из `minute_verdicts` (`reader.get_minute_verdicts`, отрезки
  `GAP` и `REPAIRED`) и `reader.get_verified_until`. Цвет минуты для UI:
  `DEGRADED` (есть в `marked`) → `GAP` → `REPAIRED` → `VERIFIED` (до
  `verified_until`) → `PROVISIONAL` (после).

### `GET /api/v1/candles` (этап B)

Свечи по тикам хранилища.

| Параметр | Значения |
|----------|----------|
| `instrument` | обязателен |
| `tf` | `1m`, `5m`, `15m`, `1h`; границы — по UTC (у МСК смещение целое, часы совпадают) |
| `from`, `to` | окно, ≤ лимита для `tf` |

```json
{
  "instrument": "SBER", "tf": "5m",
  "window": {"from": "…", "to": "…"},
  "candles": [
    {"t": "2026-11-20T07:00:00Z", "o": 307.12, "h": 307.40, "l": 306.95, "c": 307.31,
     "volume": 48210, "buy_volume": 25100, "sell_volume": 22870, "unknown_volume": 240,
     "delta": 2230, "trades": 1312}
  ],
  "contracts": [{"day": "2026-11-20", "secid": "SBER"}],
  "quality": {
    "days": [{"day": "2026-11-20", "source": "parquet", "verdict": "FINAL"}],
    "marked": [], "gap": [], "repaired": [],
    "verified_until": "2026-11-23T11:41:00Z"
  },
  "_links": {"self": {"href": "…"}, "previous": {"href": "…"},
             "events": {"href": "/api/v1/events?instrument=SBER&from=…&to=…"}}
}
```

- Объём — в лотах, как в хранилище (`lot_size` — в `/instruments`).
  Минуты без сделок свечей не дают.
- `contracts` — `secid` по дням окна (решения ролла SPEC-0014): UI помечает
  ролл, где цена прыгает на спред контрактов.
- `quality.days` — источник дня (`parquet` / `sqlite`) и вердикт SPEC-0006
  (`FINAL`, `ARCHIVE_CONSISTENT`, `MISMATCH`, `UNVERIFIABLE`, `null` —
  ещё не проверен).
- Реализация: `reader.load_ticks` (выбор источника, вынесенный из
  `get_cluster_data` без изменения результата) + `reader.get_candles`.
- `quality.days[].verdict` — вердикт календарного дня; дни выходных входят в
  торговый день понедельника и своего вердикта не имеют (`null`).

### `GET /api/v1/footprint` (этап B)

Footprint одного бара `[from, from + minutes)` — обёртка над
`get_cluster_data`.

| Параметр | Значения |
|----------|----------|
| `instrument` | обязателен |
| `from` | начало бара, кратно минуте |
| `minutes` | 1…240, по умолчанию 5 |

```json
{
  "instrument": "SBER",
  "window": {"from": "2026-11-20T07:00:00Z", "to": "2026-11-20T07:05:00Z"},
  "tick_size": 0.01,
  "levels": [{"price": 307.31, "buy_volume": 1200, "sell_volume": 340, "delta": 860}],
  "totals": {"volume": 48210, "buy_volume": 25100, "sell_volume": 22870, "unknown_volume": 240,
             "delta": 2230, "poc": 307.20, "high": 307.40, "low": 306.95},
  "quality": {"days": […], "marked": [], "gap": [], "repaired": [], "verified_until": "…"},
  "_links": {"self": {"href": "…"}, "candles": {"href": "…"}}
}
```

- Бар считается целиком за окно, а не по сетке `pd.Grouper` (при `from` не
  кратном `minutes` `Grouper` разрезал бы бар на два): `reader.get_footprint`
  — те же тики (`load_ticks`) и округление, что у `get_cluster_data`, сумма
  по цене за всё окно.
- `unknown_volume` — сделки без стороны (аукционы): в объёме есть, в
  дельте и уровнях покупок/продаж — нет (SPEC-0008 «Фильтры»).

### Ограничения окна

Худший случай — ликвидный инструмент поздним вечером, когда сегодняшний
день весь в SQLite; оценка по замерам после исправления чтения горячего дня
(сегодня ≤ 2,3 с, прошлый день из Parquet ≤ 0,1 с).

| Запрос | Лимит | Свечей / строк | Худший случай | Обычно (холодные дни) |
|--------|-------|----------------|---------------|-----------------------|
| `candles` `1m` | 2 дня | ≤ ~2 100 | ~2,4 с | < 0,2 с |
| `candles` `5m` | 7 дней | ≤ ~1 450 | ~2,9 с | < 0,5 с |
| `candles` `15m`, `1h` | 31 день | ≤ ~2 000 / 520 | ~5 с | ~1–1,5 с |
| `footprint` | 240 минут | уровни бара | ~1 с | < 0,1 с |
| `events` | 31 день, `limit` ≤ 1000 | ≤ 1000 | < 0,2 с | — |
| `quality` | 7 дней | все инструменты | ~3 с | ~0,6 с за сутки |

Дальше по истории UI листает по `_links.previous`.

## Поведение

**Сценарий: лента событий**
- Дано: сервер включён, ключ верный.
- Когда: UI запрашивает `/api/v1/events?status=revoked&from=…&to=…`.
- Тогда: только отозванные сигналы окна с причинами, новые сверху, `counts`
  по всему окну; `_links.next`, если строк больше `limit`.

**Сценарий: отсеянный сигнал**
- Дано: сигнал GAZP отсеян (`SUPPRESSED`, `degraded_minute`).
- Когда: UI запрашивает события GAZP.
- Тогда: событие есть со статусом `SUPPRESSED` и причиной; в Redis его не
  было (G-4).

**Сценарий: график по клику на событие**
- Дано: сигнал SBER, окно 07:00–07:05, минута 07:03 — `DEGRADED`
  (`stream_silence`).
- Когда: UI идёт по `_links.candles` и `_links.footprint` события.
- Тогда: свечи и footprint окна; в `quality.marked` — 07:03 с причиной (G-3);
  объём свечи 07:00 = сумма уровней footprint + `unknown_volume` (G-6).

**Сценарий: тяжёлый запрос во время торгов**
- Дано: идёт чтение свечей 1h за 31 день.
- Когда: приходит запрос footprint.
- Тогда: footprint ждёт слот; дольше 10 с — `503 BUSY`, `Retry-After: 2`.
  Сбор не задерживается (G-2).

**Сценарий: нет ключа**
- Дано: `api.enabled: true`, переменная ключа не задана.
- Тогда: сервер не стартует, в логе `API_DISABLED`; сбор работает (G-5).

**Сценарий: чужой Host**
- Когда: запрос с `Host: evil.example` (DNS rebinding).
- Тогда: `421 BAD_HOST` до проверки ключа (G-5).

## Данные и контракты

- Контракт — `docs/contracts/openapi/cluster-source-read.openapi.yaml`
  (OpenAPI 3.1). Схемы `payload` сигналов — `$ref` на
  `cluster-source-events.asyncapi.yaml`, чтобы не держать их в двух местах.
  Тесты проверяют ответы по контракту (`jsonschema`, как AsyncAPI в
  `test_events.py`).
- Конфигурация (`config.yaml`, `config.schema.json`):

  ```yaml
  api:
    enabled: false   # по умолчанию выключен
    port: 8103       # открытый вопрос
  ```

  Адрес не настраивается: всегда `127.0.0.1`.
- Ключ — переменная окружения (открытый вопрос: имя и где хранить).
- Новые методы чтения (только `SELECT`, в `database.py`):
  `SignalRepository.query_signals`, `MarketDataRepository.quality_events_between`.
- Новые функции `reader.py`: `load_ticks`, `get_candles`, `get_footprint`,
  `query_signals`, `count_signals`, `get_quality_intervals`,
  `get_marked_runs`, `get_verdict_runs`, `get_window_quality`;
  `get_cluster_data` читает SQLite только за дни без Parquet.
- Новые читающие методы репозиториев: `SignalRepository.query_signals`,
  `count_signals`, `exists`; `MarketDataRepository.quality_events_between`,
  `exists`.
- Модуль `src/cluster_source/api.py`: `ReadApi(config, repos, signal_repo,
  detector_status, token)` и `start_api` — зависимости через параметры (DI),
  без SDK.
- `amain`: после старта коллекторов и хаба — `web.AppRunner` +
  `web.TCPSite("127.0.0.1", port)`; при остановке сервер закрывается первым
  (`runner.cleanup()`), затем хаб и коллекторы. Ошибка старта (порт занят) —
  `API_FAILED` в лог, сбор продолжается.
- Новый инвариант A18 в [02-architecture.md](../02-architecture.md):
  «API только читает и не мешает сбору».

## Наблюдаемость

- `API_LISTEN 127.0.0.1:8103` (INFO) — сервер запущен.
- `API_DISABLED: нет ключа в окружении` (WARNING) — `api.enabled`, но ключа нет.
- `API_FAILED: …` (ERROR) — сервер не запустился (порт занят и т. п.).
- `API_SLOW GET /api/v1/candles 2.9 с` (INFO) — запрос дольше 1 с: путь и
  время, без заголовков.
- `API_BUSY …` (WARNING) — `503`, не дождались слота.
- `API_ERROR …` (ERROR) — `500`, с трассировкой только в лог.
- Заголовки запросов, ключ и тела ответов не логируются никогда.

## Приёмка

Тесты — `tests/test_api.py` (тест-клиент `aiohttp`, фиктивный ключ),
`tests/test_reader.py`.

| № | Критерий | Тест |
|---|----------|------|
| A-1 | Без ключа / с неверным — `401`, с чужим `Host` — `421`; ключ не попадает в лог и ответы, в том числе при `500` (G-5) | `test_api_requires_token`, `test_api_rejects_foreign_host`, `test_api_never_logs_token` |
| A-2 | Без ключа в окружении сервер не стартует; занятый порт — `API_FAILED` без исключения; слушает только `127.0.0.1` (G-5, G-2) | `test_api_disabled_without_token`, `test_api_port_busy_keeps_collecting` |
| A-3 | Только `GET`/`HEAD`; хранилища после всех запросов без изменений; отсутствующие базы не создаются (G-1) | `test_api_read_only` |
| A-4 | `/instruments`: контракт, состояние, окно норм (кэш до ночного пересчёта), состояние детекторов | `test_api_instruments`, `test_engine_detector_status` |
| A-5 | `/events`: фильтры, статусы и причины как в `signals`, `counts`, курсор без пропусков и дублей (G-4) | `test_api_events_filters`, `test_api_events_pagination` |
| A-6 | `/quality`: интервалы с состоянием на начало окна, склейка минут, отрезки `GAP`/`REPAIRED` | `test_api_quality_intervals` |
| A-7 | `/candles`: OHLC и объёмы по тикам, Parquet важнее SQLite, `contracts` по дням ролла, блок качества (G-3, G-6) | `tests/test_api.py::test_get_candles`, `test_api_candles_quality` |
| A-8 | `/footprint`: бар целиком при `from` не по сетке; объём свечи = уровни + `unknown_volume` (G-6) | `test_api_footprint_matches_candle` |
| A-9 | Окно больше лимита — `400 WINDOW_TOO_LARGE`; занятый слот дольше срока — `503 BUSY` (G-2) | `test_api_window_limits`, `test_api_busy` |
| A-10 | Чтение — в потоке: цикл событий свободен во время тяжёлого чтения; `API_SLOW` (G-2) | `test_api_reads_off_loop` |
| A-11 | `get_cluster_data` не читает SQLite за дни с Parquet, результат прежний | `tests/test_reader.py::test_cluster_data_skips_hot_for_parquet_days` |
| A-12 | Ответы соответствуют OpenAPI-контракту (`payload` — по схемам AsyncAPI) | `check()` в каждом тесте `tests/test_api.py` |

## Затронутые документы

[02-architecture.md](../02-architecture.md) (компонент, инвариант A18),
[04-configuration.md](../04-configuration.md) и `contracts/schemas/config.schema.json`
(раздел `api`), [08-footprint-reader.md](../08-footprint-reader.md)
(`load_ticks`, `get_candles`, чтение горячего дня),
[09-external-integrations.md](../09-external-integrations.md) (входящий API),
[10-operations.md](../10-operations.md) (включение, ключ, проверка `curl`),
`docs/contracts/openapi/cluster-source-read.openapi.yaml`, AGENTS.md.

## Открытые вопросы

- [x] **Порт.** Предлагаю `8103`: `8100` — эмулятор, `8101` — робот, `8102`
  сейчас занят другим процессом Python.
- [x] **Ключ.** Предлагаю переменную `CLUSTER_SOURCE_API_TOKEN` (как
  `CLUSTER_SOURCE_REDIS_PASSWORD`). У ClusterSource нет `.env`: либо задавать
  в окружении запуска, как пароль Redis, либо научить процесс читать `.env`
  (в `.gitignore`). Ключ не логируется и не печатается, в тестах — только
  фиктивный. Серверу UI нужна своя переменная с тем же значением (этап 2).
- [x] **Только `127.0.0.1`** без настройки адреса и с проверкой `Host`, как у
  робота, — подтвердить.
- [x] **Формат.** `application/hal+json` + `_links` (как
  `/api/v1/clusters/report` робота), ошибки — `application/problem+json` с
  `code` (как основной API робота; экспортные маршруты робота отдают
  `{code, message}`). Предлагаю problem+json.
- [x] **Контракт** `docs/contracts/openapi/cluster-source-read.openapi.yaml`;
  отдавать ли его по `GET /openapi.yaml` без ключа (робот так делает, секретов
  в нём нет).
- [x] **Где работает сервер.** Предлагаю внутри `amain` на `aiohttp.web`
  (уже в зависимостях), чтения через `asyncio.to_thread`, один тяжёлый слот.
  Замер: пауза цикла событий до 0,2 с, детекторы деградации этого не
  замечают. Альтернатива — отдельный процесс `cluster-source-api`: нулевой
  риск для сбора и отдельный перезапуск, но второй процесс в эксплуатации и
  нет состояния детекторов из памяти движка (только оценка по окну норм).
- [x] **Ключ инструмента** — `instrument` = ключ хранения (`Si_CONTINUOUS`),
  `secid` — только фильтр событий. В задаче UI фигурирует `secid`; для
  непрерывного фьючерса он меняется при ролле.
- [x] **Лимиты окна** — таблица «Ограничения окна»; в первую очередь `1m` —
  2 дня и `15m`/`1h` — 31 день.
- [x] **Полоска здоровья**: кроме `DEGRADED` показывать вердикты сверки
  (`GAP`, `REPAIRED`, `verified_until`) — предлагаю да, иначе
  `PROVISIONAL` и `VERIFIED` выглядят одинаково.
- [x] **Окно событий** — по `window_to`, как `reader.get_signals` (есть
  индекс); альтернатива — по `emitted_at`.
- [x] **Правило «no raw SQL in business logic»**: обработчики вызывают
  только `reader` и читающие методы репозиториев; два новых метода
  репозиториев выше — подтвердить.

## Журнал решений

- **2026-11-23** — Реализовано: `api.py`, функции `reader`, читающие методы
  репозиториев, `SignalEngine.detector_status`, запуск в `amain`, контракт
  OpenAPI; 18 тестов приёмки. Живая проверка на данных прода (только чтение,
  фиктивный ключ, 56 инструментов): `/instruments` 0,41 / 0,17 с (кэш окна
  норм), `/quality` за сутки 0,52 с, `/candles` CR 1m за сутки (сегодня в
  SQLite) 1,3 с, SBER 5m за 7 дней 0,5 с, Si 1h за 31 день 3,3 с,
  `/footprint` SBER 5 мин 0,06 с, CR 240 мин 0,6 с. Ответ свечей — до
  255 КБ. По ходу замечено: в проде с 20.11 12:08 МСК нет ни одного сигнала,
  в логе только `SIGNALS_PAUSED` (очередь детекторов переполнена) — к API не
  относится, разбирается отдельно. Статус «Готово» — после включения в проде.
- **2026-11-23** — Согласовано владельцем продукта без правок: открытые вопросы
  закрыты предложенными вариантами — порт `8103`; ключ — переменная окружения
  `CLUSTER_SOURCE_API_TOKEN` в окружении запуска, как пароль Redis (`.env`
  процесс не читает); только `127.0.0.1` с проверкой `Host`;
  `application/hal+json` + `application/problem+json` с `code`; контракт
  отдаётся по `GET /openapi.yaml` без ключа; сервер внутри `amain` на
  `aiohttp.web`; ключ инструмента — ключ хранения, `secid` — фильтр событий;
  лимиты окна — по таблице; полоска здоровья показывает и вердикты сверки;
  окно событий — по `window_to`; два новых читающих метода репозиториев.
- **2026-11-23** — Черновик. MVP A + B выбран владельцем 2026-11-23; вердикт
  clusters-v1 остаётся в роботе. Замеры чтения — в «Зачем».
