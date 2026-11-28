## ADDED Requirements

### Requirement: Проверка перед публикацией
`publish` SHALL NOT переобучать модель и SHALL перед публикацией проверить: наличие всех обязательных файлов раскладки (`input/input.csv.gz`, `input/request.json`, `examples/manifest.json`, четыре файла `selection/`, четыре файла `selection/bundle/`, два файла `evaluation/`); отсутствие ключей-каталогов; равенство `model_id` по манифесту комплекта, его пересчёта и `selected.json`; хеши файлов комплекта; совпадение `mlflow_run_id` выбранного кандидата в `experiments.json` и `selected.json`; число строк Parquet каждой части `examples/` с `n` из `examples/manifest.json`; пересчёт четырёх test-записей по `test_predictions.parquet` (`n`, `n_positive` точно, метрики с допуском `1e-9`). Любое расхождение SHALL завершать стадию ошибкой без записи `result.json`.

#### Scenario: Испорченный комплект
- WHEN хеш `pipeline.joblib` не совпадает с манифестом
- THEN `publish` завершается ошибкой, `result.json` не появляется, `current.json` прежний

### Requirement: Порядок публикации
`publish` SHALL сначала выставить у parent теги `selected_experiment_id`, `model_id`, `result_uri=s3://hw3/runs/<id>/result.json`, `status=ready` и завершить parent со статусом `FINISHED`, затем записать `runs/<id>/result.json` и только после этого одним объектом заменить `current.json`. `result.json` SHALL содержать `contract_version`, `execution_id`, `submission_sha`, `input_sha256`, `model_id`, `parent_mlflow_run_id`, `status="ready"` и `files` — `{path, sha256}` для всех объектов под `runs/<id>/`, кроме самого `result.json`, с путями относительно `runs/<id>/`, в порядке сортировки. `current.json` SHALL содержать `execution_id`, `result_uri` и `sha256` байтов `result.json`.

#### Scenario: Успешная публикация
- WHEN `publish` завершилась успешно
- THEN `current.json` указывает на `runs/<id>/result.json`, его `sha256` совпадает с хешем `result.json`, а `files` перечисляет ровно все прочие объекты исполнения с верными хешами

#### Scenario: Сбой до публикации
- WHEN любая более ранняя стадия исполнения завершилась ошибкой
- THEN `publish` не выполняется, `result.json` этого исполнения нет, `current.json` указывает на прежний успешный результат
