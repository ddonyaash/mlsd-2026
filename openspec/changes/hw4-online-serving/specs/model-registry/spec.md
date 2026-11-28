# model-registry

## ADDED Requirements

### Requirement: Обучение по расписанию @once
DAG `hw4_training` SHALL иметь `schedule="@once"`, `catchup=False`, `max_active_runs=1` и задачи `init_schema >> [train_logistic, train_boosting] >> activate_default`; ручной `airflow dags trigger` в `airflow-init` MUST NOT использоваться (DAG ещё не в базе метаданных).

#### Scenario: Обучение запускается само
- **WHEN** поднимается `airflow-scheduler`
- **THEN** DAG `hw4_training` выполняется ровно один раз без ручного запуска

### Requirement: Две модели в MLflow
Система SHALL регистрировать в MLflow Model Registry ровно две модели: `hw4-logistic` (StandardScaler + LogisticRegression(C=1.0, max_iter=1000, random_state=2026)) и `hw4-boosting` (StandardScaler + GradientBoostingClassifier(random_state=2026)); при одноклассовой выборке — DummyClassifier(strategy="prior", random_state=2026). Целевая переменная — покупка клиента в `[as_of, as_of+30д)`, точки отсечения каждые 14 дней внутри периода наблюдения.

#### Scenario: Версии зарегистрированы
- **WHEN** DAG завершился
- **THEN** у `hw4-logistic` и `hw4-boosting` есть версия `1` в MLflow

### Requirement: Артефакты версии
Каждая версия SHALL содержать артефакты `pipeline.joblib`, `schema.json` (`{"features": [8 признаков в порядке применения]}`) и `manifest.json` (`{"files": {имя: sha256}}`), а источник версии — `runs:/<run_id>/`.

#### Scenario: Загрузка по паре имя+версия
- **WHEN** model-service скачивает `models:/hw4-logistic/1`
- **THEN** в каталоге есть `pipeline.joblib` и `schema.json`

### Requirement: Начальная активная версия
Задача `activate_default` SHALL, если `hw4.active_model` пуста, вставить строку (`hw4-logistic`, последняя версия, `activation_id='startup'`, `state_id='startup-0001'`) с `ON CONFLICT (activation_id) DO NOTHING`.

#### Scenario: Health после обучения
- **WHEN** DAG завершился на чистой среде
- **THEN** `GET /health` возвращает `200` с `model_name=hw4-logistic`, `model_version=1`
