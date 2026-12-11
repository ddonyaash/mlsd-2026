# HW6 — прогноз недельного спроса NYC TLC (контракт `hw6-forecast-v1`)

Система принимает суточные события зон и задания прогноза через Redis Streams,
агрегирует спрос по 43 срезам (`data/slices.json`), обслуживает версии модели
отдельными адресуемыми компонентами, ведёт допуск, выпуск, откат,
переобучение, мониторинг качества и сдвига, алерты и метрики Prometheus.

## Источники данных и календарь

- Данные: NYC TLC Trip Record Data (yellow taxi), public domain (NYC Open Data
  Terms of Use), атрибуция NYC TLC —
  <https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page>. В проекте
  используются только поставки курса из `data/` (обучающий корпус, прокси,
  локальный validation); 2017 год для выбора модели не использовался.
- Календарь: неделя — понедельник–воскресенье, идентификатор — понедельник.
  `observed_from` 2015-01-05, `observed_until` 2018-01-01, `reference_until`
  2016-09-01 (из `request.json`, не зашиты). Признаки календаря — ISO-номер
  недели (`week_sin`, `week_cos`) и `trend = (as_of − 2015-01-05).days / 364`
  по определениям курсовой схемы (`data/SCENARIOS.md`). Праздничные календари
  не используются.
- Политика: `config/policy.json`; значения `request.json.policy` важнее.

## Модель (`train_entrypoint`: `python -m hw6.train`)

Линейная регрессия без свободного члена на признаках курсовой схемы
(`schema.json` — те же 11 признаков в том же порядке, ненулевые веса у
`lag_1`, `lag_52`, `ma_4`): `value = max(0, Σ wᵢ·xᵢ)`, артефакт
`weights.json`. Цели — недели корпуса, у которых лаг 52 лежит внутри корпуса
(2016 год при обучении на 2015–2016). Недели без единого события (например,
вырезанные validation-недели) не используются как цели, а для лагов
интерполируются по соседним неделям. Выбор модели — по разрешённым источникам:
рекомендуемый тест 2016-09-26 … 2016-10-31 (MAE ≈ 1843) и открытый прокси
(MAE 2528.9 по 2236 парам через весь контур; в полосе — между `ridge` 2454.8 и
`ens_ridge_lag52_zero_seasonal` 2914.0, лучше наивных моделей).

## Сервисы (`compose.yaml`)

| Сервис | Роль |
|---|---|
| `gateway` | единственный опубликованный порт 8080, все эндпоинты §15 |
| `stream-worker` | обработчик потоков `hw6:events`/`hw6:requests` (группа `hw6-workers`), точки остановки; `manifest.handler_services` |
| `model-host` | компонент на каждую версию из `models/`: `model-host:8100+k`, карта — `GET /model/components` |
| `trainer` | исполняет `train_entrypoint` для `POST /admin/retrain` (без доступа к validation) |
| `monitor` | `GET /metrics` (Prometheus) и периодическая оценка `stream_lag` |
| `redis`, `mlflow`, `prometheus`, `grafana` | транспорт, runs обучения (эксперимент `hw6`), метрики, dashboard `hw6-forecast` |

Состояние — SQLite (WAL) на томе `state`: события, недельный спрос, журнал
терминальных исходов по ID записи, зафиксированные выборы, прогнозы, решения
допуска/выпуска/отката, алерты, счётчики. Подтверждение записи (XACK) — только
после коммита её исхода.

## Команды

```bash
cd hw6
sh data/tools/stage_input.sh /tmp/hw6-stage
export HW6_INPUT_DIR=/tmp/hw6-stage/input HW6_VALIDATION_DIR=/tmp/hw6-stage/validation
docker compose up -d --build        # без --wait: /health = 503 до активации

# начальное обучение (в образе обработчика, validation не смонтирован)
ENTRY=$(python3 -c 'import json;print(json.load(open("manifest.json"))["train_entrypoint"])')
docker compose run --rm --no-deps -T -e HW6_INPUT_DIR=/input -e HW6_MODEL_OUT=/models \
  -e HW6_WORK_DIR=/models/.work/initial --entrypoint sh stream-worker -c "$ENTRY"
curl -s -X POST localhost:8080/admin/activate -H 'Content-Type: application/json' \
  -d '{"model_name":"demand-ridge","model_version":"1","activation_id":"a-local-1","initial":true}'
curl -s localhost:8080/health

# сценарии: data/SCENARIOS.md; самопроверка runbook
python3 data/runbook/selfcheck.py runbook.md
# чистый запуск
docker compose down -v --remove-orphans && rm -rf models/*/ && docker compose up -d --build
```

Конвейер пишет `<HW6_WORK_DIR>/demand-ridge/<version>/` (`weights.json`,
`schema.json`, `manifest.json` с хешами). При прямом запуске он сам выполняет
системный шаг: сверка хешей, run в MLflow (теги `hw6.*`), атомарное
переименование в `HW6_MODEL_OUT/<model>/<version>/` без перезаписи; при
`POST /admin/retrain` тот же шаг выполняет сервис `trainer`.

Блокировка версии на локальном стенде — как на сервере: правило iptables в
сетевом пространстве `model-host` на порт из `GET /model/components`.
