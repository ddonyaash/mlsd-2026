# HW6. Runbook: сигнал → диагноз → проверка → действие → результат

Runbook для пяти видов алертов контракта `hw6-forecast-v1` (§12): `drift`,
`input_quality`, `event_conflict`, `stream_lag`, `quality`. Все решения
принимаются по снимку состояния: `GET /monitor/report`, `GET /model`,
`GET /monitor/alerts` и пороги политики (`policy.min_matured`,
`policy.quality_threshold`, `policy.delta`, `policy.rollback_failures`;
значения берутся из `request.json.policy`, иначе из `config/policy.json`).

Действия, которые существуют в системе:

- **retrain** — `POST /admin/retrain` (синхронно: обучение, публикация версии,
  оценка на validation; ответ содержит `decision` и `evaluation_id`);
- **rollback** — `POST /admin/rollback {"reason", "rollback_id"}` (переключение на
  `previous_version`);
- **hold** — документированное бездействие: `POST /monitor/alerts/{id}/ack`
  без переключения версии и контроль повторным `GET /monitor/report`;
- **восстановление обработчика событий** (для `stream_lag`, вне API) — сервис
  из `manifest.handler_services` (`stream-worker`):
  `docker compose restart stream-worker`; обработчик дочитывает свои
  неподтверждённые записи (XAUTOCLAIM), журнал исходов исключает двойной учёт;
- **восстановление компонента модели** (для `stream_lag`, вне API) — адрес
  версии берётся из `GET /model/components` (`components.<model_name>.<version>`
  = `model-host:<port>`), компонент живёт в сервисе `model-host`: снять
  блокировку порта / `docker compose restart model-host`, затем проверить
  прямой вызов `POST /predict` по этому адресу.

`ack` никогда не считается устранением причины: он только подтверждает, что
оператор увидел сигнал. Проверки — только эндпоинты §15 (`/monitor/report`,
`/monitor/alerts`, `/model`, `/model/components`, `/stream/status`,
`/stream/rejections`, `/facts`, `/forecasts/{request_id}`, `/metrics`), MLflow
(эксперимент `hw6`) и логи сервисов.

## Порядок при нескольких открытых алертах

Правило одно для всех разделов: **сервис → данные → модель → сдвиг**.

1. `stream_lag` — первым: пока обработчик или компонент модели стоит, ни
   спрос, ни метки, ни прогнозы не обновляются, и любые выводы о данных и
   модели преждевременны.
2. `input_quality` и `event_conflict` — вторыми: грязные или противоречивые
   входы портят признаки и метки; пока они не разобраны, MAE не доказывает
   вину модели.
3. `quality` — третьим: ветка модели (retrain / rollback) открывается только
   при чистых входах и работающем сервисе.
4. `drift` — последним: сдвиг сам по себе действия над моделью не требует; он
   разбирается через строку `quality`.

Пока более ранний вид открыт и не разобран, более поздний ждёт (hold), даже
если его условие выполнено.

## Исходы после действия

- **retrain → `decision = "admit"`**: активировать кандидата
  `POST /admin/activate` с `model_name`, `candidate_version` и `evaluation_id`
  из ответа retrain; результат — `GET /model`: `model_version` = кандидат,
  новые `GET /forecasts/{request_id}` несут эту версию, через зрелые недели
  `quality.by_version.<model>.<version>.mae` новой версии ниже
  `policy.quality_threshold`.
- **retrain → `decision = "reject"`** (`reason`: `delta_not_met`,
  `training_failed`, `incomplete_evaluation`, …): остаться на действующей
  версии, hold и эскалация владельцу модели; повторно переобучать на тех же
  данных нельзя — `GET /model` → `last_evaluation.decision = "reject"` уже
  показывает, что кандидат не лучше на `policy.delta`.
- **rollback**: результат — `GET /model`: `model_version` = бывшая
  `previous_version`, `last_rollback.kind = "manual"`; новые задания
  (`GET /forecasts/{request_id}`) несут прежнюю версию; через зрелые недели
  MAE прежней версии остаётся ниже порога. `409 no_previous_version` — отката
  нет: ветка retrain или эскалация.
- **После устранения проблемы данных** (исправленные отправки, `closed_until`
  догнал `now`): если `quality.by_version.<model>.<version>.mae` всё ещё выше
  `policy.quality_threshold` при `n ≥ policy.min_matured` — переходим в ветку
  модели (раздел `quality`).
- **После `ack`**: пока условие ложно, новых алертов этого вида нет; если
  условие снова истинно на следующей проверке, создаётся **новый** алерт того
  же вида с новым `id` — это ожидаемо и означает, что причина не устранена.

## Сводная таблица

| Вид алерта | Условие (поле, порог) | Что доказывает | Чего не доказывает | Диагноз: данные / модель / сервис | Первая проверка (эндпоинт, поле, ожидание) | Действие | Наблюдаемый результат |
|---|---|---|---|---|---|---|---|
| `drift` | `GET /monitor/report` → `drift.status = "drift"`: `drift.reference.frozen = true`, `drift.statistic ≥ 0.20`, `drift.reference.n ≥ 200` и `drift.current.n ≥ 200`, все недели окна закрыты | доли фактического спроса закрытых недель разошлись с замороженным эталоном | потерю качества, вину модели, пользу переобучения | данные — реальное изменение спроса или грязные входы; модель — только если `quality` доказывает падение; сервис — если `closed_until` отстаёт | `quality.by_version.<model>.<version>.n` против `policy.min_matured`, `mae` против `policy.quality_threshold`; `input_quality.since_last_advance.invalid_events`, `closed_until` = `now`, `stream_health` в нуле | `n < policy.min_matured` или MAE в норме → hold; MAE выше порога при чистых входах → ветка `quality` (retrain / rollback) | повторный `GET /monitor/report`: `quality…n` растёт до `policy.min_matured`, решение по `mae` |
| `input_quality` | окно закрыто успешным `POST /admin/time`; `invalid_events / received ≥ 5 %` при `received ≥ 20` | часть событий окна не прошла схему и не вошла в спрос | что модель ошибается | данные — источник; модель и сервис исключаются | `GET /stream/rejections?kind=event&reason=invalid_event`; `input_quality.since_last_advance.received`, `invalid_events`, `labels.immature` | hold, эскалация источника: исправленная отправка с тем же `event_id` до закрытия | `since_last_advance.invalid_events` около нуля в следующем окне, `labels.immature` переходит в `labels.matured` |
| `event_conflict` | курсор `input_quality.conflicts + requests_conflict` ушёл вперёд | источник прислал записи, противоречащие принятым; они не применены | что спрос изменился или модель ошибается | данные — источник (подтип `event_id` или `daily_pair`) | `GET /stream/rejections?reason=conflict`: `detail`; `input_quality.conflicts` | hold, эскалация источника по подтипу | `conflicts` не растёт в повторном `GET /monitor/report` и `GET /stream/status` |
| `stream_lag` | `stream_health.oldest_pending_idle_seconds ≥ 120` | какая-то запись ждёт ≥ 120 с | что модель плохая или данные грязные | сервис: обработчик событий или компонент модели | `stream_health.events_pending` против `stream_health.requests_pending`; `GET /model` → `failure_streak`; `GET /admin/pause` | `events_pending` растёт → восстановить обработчик; `requests_pending` растёт при `events_pending = 0` → восстановить компонент модели (или rollback, если прежняя версия доступна) | `events_pending` и `requests_pending` → 0, `oldest_pending_idle_seconds < 120`, `last_event_id` растёт |
| `quality` | `quality.by_version.<model>.<version>.status = "degraded"`: `mae > policy.quality_threshold` при `n ≥ policy.min_matured` | накопленная ошибка сохранённых прогнозов по зрелым меткам велика | причину и пользу переобучения | данные, сервис или модель — по проверкам ниже | входы и сервис (`since_last_advance.invalid_events`, `conflicts`, `closed_until`, `stream_health`), затем `GET /model`: `model_version`, `previous_version`, `last_evaluation.decision` | грязные входы → hold; чистые: нет оценки и нет прежней → retrain; `last_evaluation.decision = admit` и прежняя в норме → rollback; уже `reject` → hold и эскалация | `GET /model` → новая версия; `quality…mae` ниже порога через зрелые недели |

## `drift`

- **Сигнал:** `GET /monitor/report` → `drift.status = "drift"` (critical): эталон
  заморожен (`drift.reference.frozen = true`), `drift.statistic ≥ 0.20`,
  `drift.reference.n ≥ 200` и `drift.current.n ≥ 200`, все недели текущего окна
  закрыты. При `drift.status = "insufficient_data"` (`n < 200`) или
  `drift.status = "ok"` с предварительным `statistic` алерта нет.
- **Диагноз:**
  - данные — спрос действительно перераспределился по срезам (реальное
    изменение) либо часть событий не дошла (тогда открыт `input_quality`);
  - сервис — `closed_until` отстаёт от `now` или pending не в нуле: последние
    недели окна неполные; тогда сначала раздел `stream_lag`;
  - модель — виновата, только если раздел `quality` доказывает падение
    (`n ≥ policy.min_matured` и `mae > policy.quality_threshold`); иначе эта
    гипотеза остаётся открытой, а не подтверждённой.
- **Что доказывает и чего не доказывает:** доказывает, что доли фактического
  спроса по срезам за закрытые недели разошлись с замороженным эталоном.
  Не доказывает потерю качества, вину модели и пользу переобучения.
- **Первая проверка:** `GET /monitor/report` →
  `quality.by_version.<model>.<version>.n` действующей версии против
  `policy.min_matured` и `quality.by_version.<model>.<version>.mae` против
  `policy.quality_threshold`; входы — `input_quality.since_last_advance.invalid_events`
  (доля ниже 5 % от `received`), `closed_until` равен `now`, `stream_health`
  (`events_pending = 0`, `requests_pending = 0`); `GET /model` →
  `last_evaluation`, `previous_version`.
- **Действие (ветки):**
  - недостаточно данных: `quality…status` = `not_assessed` или
    `insufficient_data` (`n < policy.min_matured`) → **hold** (ack без
    переключения, контроль повторным `GET /monitor/report`);
  - зрелых достаточно и `mae ≤ policy.quality_threshold` → **hold**: сдвиг без
    потери качества, модель не трогаем;
  - зрелых достаточно, `mae > policy.quality_threshold`, входы чистые и сервис
    в норме → ветка модели из раздела `quality`: `last_evaluation = null` и
    `previous_version = null` → **retrain** (`POST /admin/retrain`);
    действующая допущена (`last_evaluation.decision = "admit"`), а прежняя в
    норме → **rollback**; уже был `reject` → hold и эскалация;
  - входы грязные или сервис застрял → разделы `input_quality`,
    `event_conflict`, `stream_lag` (по правилу порядка).
- **Наблюдаемый результат:** для hold — повторный `GET /monitor/report`: когда
  `quality…n ≥ policy.min_matured`, решение по `mae`; выше порога при чистых
  входах → ветка модели, в норме → остаёмся на действующей версии. Для retrain /
  rollback — как в разделе «Исходы после действия». После ack истинное условие
  создаст новый алерт `drift` — это ожидаемо.

## `input_quality`

- **Сигнал:** окно закрыто успешным `POST /admin/time` (изменились `now` или
  `closed_until`), и в закрывшемся окне `invalid_events / received ≥ 5 %` при
  `received ≥ 20`. Текущее окно видно в `GET /monitor/report` →
  `input_quality.since_last_advance.received` и
  `input_quality.since_last_advance.invalid_events` (сбрасываются при каждом
  изменении времени; `GET /monitor/report` этот вид не открывает).
- **Диагноз:**
  - данные — источник прислал записи, не прошедшие схему (поле, тип,
    неизвестная зона, отрицательный `trip_count`); они не вошли в спрос
    затронутых дней, признаки и метки этих недель занижены;
  - модель — исключается: событие не дошло до признаков;
  - сервис — исключается, если `stream_health` в нуле и `closed_until`
    движется.
- **Что доказывает и чего не доказывает:** доказывает, что часть событий окна
  не прошла схему и не вошла в спрос. Не доказывает, что модель ошибается.
- **Первая проверка:** `GET /stream/rejections?kind=event&reason=invalid_event` —
  какие записи и зоны; `GET /monitor/report` →
  `input_quality.since_last_advance.received` и `invalid_events`,
  `input_quality.conflicts`, `closed_until` против `now`, `labels.immature`;
  если открыт `quality` — `n` и `mae` действующей версии.
- **Действие:** **hold** и эскалация источника данных: исправленные отправки с
  тем же `event_id` до закрытия истории (ID у отклонённых не фиксировался).
  Версию не переключать: не retrain и не rollback.
- **Наблюдаемый результат:** повторный `GET /monitor/report`:
  `input_quality.since_last_advance.invalid_events` около нуля в следующем
  окне, `closed_until` догоняет `now`, `labels.immature` переходит в
  `labels.matured`. Если после этого `mae` всё ещё выше
  `policy.quality_threshold` при `n ≥ policy.min_matured` → ветка модели
  (раздел `quality`). После ack истинное условие в новом окне создаст новый
  алерт — это ожидаемо.

## `event_conflict`

- **Сигнал:** курсор `conflicts + requests_conflict` (`GET /stream/status`,
  `GET /monitor/report` → `input_quality.conflicts`) ушёл вперёд относительно
  значения при прошлой проверке.
- **Диагноз:**
  - данные — источник противоречит принятым записям: конфликт `event_id`
    (известный ID, другое содержимое) или `daily_pair` (новый ID, та же пара
    `(zone_id, date)`, другой `trip_count`); для заданий — `request_id` с
    другим содержимым;
  - модель — исключается: противоречащие записи не применены;
  - сервис — исключается при нулевых pending.
- **Что доказывает и чего не доказывает:** доказывает, что пришли записи,
  противоречащие принятым, и они не применены. Не доказывает, что спрос
  изменился или что модель ошибается.
- **Первая проверка:** `GET /stream/rejections?reason=conflict` → поле `detail`
  (`event_id` / `daily_pair` / `request_id`); `input_quality.conflicts` в
  `GET /monitor/report`; `closed_until` против `now`.
- **Действие:** **hold** и эскалация источника по подтипу: для `event_id` —
  новое содержимое с новым `event_id`; для `daily_pair` — принятая суточная
  сумма в прогоне не меняется. Версию не переключать.
- **Наблюдаемый результат:** `input_quality.conflicts` не растёт в повторном
  `GET /monitor/report` и `GET /stream/status` после исправления источника.
  После ack повторный рост курсора создаст новый алерт — это ожидаемо.

## `stream_lag`

- **Сигнал:** `GET /monitor/report` →
  `stream_health.oldest_pending_idle_seconds ≥ 120` (максимум по обоим
  потокам). Во время паузы (`GET /admin/pause` → `paused_at`) и блокировки
  компонента модели алерт возможен и не ложный.
- **Диагноз (сервис):**
  - застрял обработчик событий: `stream_health.events_pending` растёт, время
    и закрытие не движутся (`closed_until` отстаёт от `now`), прогнозы не
    фиксируются;
  - недоступен компонент модели: `stream_health.requests_pending` растёт при
    `stream_health.events_pending = 0`; `GET /model` → `failure_streak`
    растёт (отказы вызова; при `policy.rollback_failures` подряд —
    автоматический откат, `last_rollback.kind = "automatic"`);
  - модель и данные — исключаются: это не доказательство плохой модели.
- **Что доказывает и чего не доказывает:** доказывает, что какая-то запись
  ждёт не менее 120 с. Не доказывает, что модель плохая или данные грязные.
- **Первая проверка:** `GET /monitor/report` → `stream_health.events_pending`
  против `stream_health.requests_pending`, `closed_until` против `now`;
  `GET /model` → `failure_streak`; `GET /model/components` — адрес
  действующей версии; `GET /admin/pause` — не сработала ли точка остановки;
  `GET /stream/status` → `last_event_id`, `last_request_id`.
- **Действие:**
  - `events_pending` растёт, `requests_pending = 0` → **восстановить
    обработчик событий**: `docker compose restart stream-worker` (сервис из
    `manifest.handler_services`), при сработавшей паузе — `POST /admin/resume`;
  - `requests_pending` растёт при `events_pending = 0` → **восстановить
    компонент модели** по адресу из `GET /model/components` (снять блокировку
    порта, `docker compose restart model-host`, проверить прямой
    `POST /predict`); если прежняя версия есть (`previous_version` не `null`) и
    её компонент отвечает — допустим **rollback**, тогда новые задания
    обслужит прежняя версия, а зафиксированные ждут свою;
  - retrain здесь не действие.
- **Наблюдаемый результат:** hold здесь не действие: `stream_health.events_pending`
  и `stream_health.requests_pending` → 0, `oldest_pending_idle_seconds < 120`
  в `GET /monitor/report`, `last_event_id` растёт в `GET /stream/status`,
  задания завершаются с сохранённым выбором (`GET /forecasts/{request_id}` →
  `status = "ok"`), `failure_streak` → 0. Только после этого ack `stream_lag`.

## `quality`

- **Сигнал:** `GET /monitor/report` →
  `quality.by_version.<model>.<version>.status = "degraded"` для действующей
  версии (`GET /model` → `model_name`, `model_version`):
  `mae > policy.quality_threshold` при `n ≥ policy.min_matured`. Статусы
  `not_assessed` (`n = 0`, метрики `null`) и `insufficient_data`
  (`n < policy.min_matured`) — недостаточно данных.
- **Диагноз:**
  - данные — грязные входы (`input_quality.since_last_advance.invalid_events`
    ≥ 5 % от `received`, растущий `input_quality.conflicts`, `closed_until`
    отстаёт от `now`, много `labels.immature`): метки и признаки неполны;
  - сервис — pending не в нуле (`stream_health`), `failure_streak` растёт;
  - модель — если входы и сервис чисты: действующая версия хуже, чем нужно.
- **Что доказывает и чего не доказывает:** доказывает, что накопленная ошибка
  сохранённых прогнозов действующей версии по зрелым меткам выше порога. Не
  доказывает причину (данные / модель / сервис) и пользу переобучения:
  кандидат сравнивается с действующей на validation по `policy.delta` и может
  быть отклонён.
- **Первая проверка:** сначала данные и сервис — `GET /monitor/report` →
  `input_quality.since_last_advance.invalid_events` и `received`,
  `input_quality.conflicts`, `closed_until` против `now`, `labels.immature`,
  `stream_health`; затем `GET /model` → `model_version`, `previous_version`,
  `last_evaluation.decision`, `failure_streak`; `quality` прежней версии
  (`quality.by_version.<model>.<previous_version>.mae` и `n`).
- **Действие (ветки):**
  - недостаточно данных (`n < policy.min_matured`, `not_assessed`,
    `insufficient_data`) → **hold**;
  - входы грязные или сервис застрял → **hold** и разделы `input_quality` /
    `event_conflict` / `stream_lag`, не retrain;
  - входы чистые, `last_evaluation = null` и `previous_version = null` →
    **retrain** (`POST /admin/retrain`);
  - входы чистые, действующая была допущена по validation
    (`last_evaluation.decision = "admit"`), а прежняя версия в онлайне лучше
    (`mae` прежней ниже `policy.quality_threshold`) и её компонент доступен
    (`GET /model/components`) → **rollback** (`POST /admin/rollback`);
  - оценка кандидата уже была и `last_evaluation.decision = "reject"` →
    **hold** и эскалация владельцу модели, не цикл переобучения.
- **Наблюдаемый результат:** после retrain с `admit` и `activate` —
  `GET /model` → `model_version` = кандидат, новые прогнозы с этой версией;
  после rollback — `model_version` = прежняя, `last_rollback.kind = "manual"`;
  через зрелые недели `quality…mae` действующей ниже `policy.quality_threshold`.
  После исправления данных повторный `GET /monitor/report`: если `mae` всё ещё
  выше порога при `n ≥ policy.min_matured` → ветка модели. После ack истинное
  условие создаст новый алерт `quality` — это ожидаемо.
