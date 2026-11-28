# offline-features

## ADDED Requirements

### Requirement: Классификация строк
Строка SHALL считаться отменой, если `invoice_id` начинается с `C` без учёта регистра; покупкой — если она не отмена и `quantity > 0` и `unit_price > 0`. Строки с пустым `customer_id` SHALL исключаться.

#### Scenario: Отмена с положительными значениями не покупка
- **WHEN** строка `invoice_id=C1` имеет `quantity=1` и `unit_price=10`
- **THEN** она учитывается как отмена и не учитывается как покупка

### Requirement: Восемь признаков
Для пары `client_id` + `as_of` система SHALL вычислять, с окнами `[as_of-90д, as_of)` и `[as_of-30д, as_of)`: `order_count_90d` (число строк-покупок), `total_amount_90d` (сумма `quantity*unit_price`, 6 знаков), `average_order_amount_90d` (`total/count`, half-even, 2 знака, `0.00` при нуле), `days_since_last_order` (календарные дни от последней покупки до `as_of` по всей истории, `-1` если покупок нет), `distinct_stock_codes_90d`, `return_rate_90d` (отмены/(покупки+отмены), half-even, 6 знаков, `0` при нулевом знаменателе), `order_count_30d`, `total_amount_30d`.

#### Scenario: Эталон фикстуры
- **WHEN** считаются признаки клиента `A` на `2011-03-01T00:00:00` по `hw4/data/history.csv.gz`
- **THEN** результат совпадает с `hw4/data/expected_features.json`: `order_count_90d=3`, `total_amount_90d=55.000000`, `average_order_amount_90d=18.33`, `days_since_last_order=9`, `return_rate_90d=0.250000`

### Requirement: Популяция снимка
В снимок SHALL входить каждый клиент, у которого есть хотя бы одна строка строго до `as_of`.

#### Scenario: Клиент без строк до даты
- **WHEN** у клиента все строки не раньше `as_of`
- **THEN** строки этого клиента для данного `as_of` нет

### Requirement: Parquet признаков
`feature-build` SHALL читать `/input/request.json` и `/input/<input_path>`, считать признаки для каждого `snapshots[].as_of` и записывать один файл `offline/features/features.parquet` в бакет `hw4` SeaweedFS со схемой: `client_id` string, `as_of` string (как в request.json), `order_count_90d`/`days_since_last_order`/`distinct_stock_codes_90d`/`order_count_30d` int64, `total_amount_90d` и `total_amount_30d` decimal128(20,6), `average_order_amount_90d` decimal128(20,2), `return_rate_90d` decimal128(10,6). Процесс SHALL завершаться через `os._exit(main())`.

#### Scenario: Типы колонок
- **WHEN** проверка читает Parquet
- **THEN** денежные колонки имеют тип decimal, а не string

### Requirement: Ключи Redis
`feature-loader` SHALL для каждой строки Parquet записывать ключ `hw4:features:<client_id>:<as_of>`, где `as_of` — полная строка из Parquet (например `2011-03-01T00:00:00`), со значением JSON `{"client_id", "as_of", <8 признаков>}`; decimal-значения — строки с полной шкалой (`"55.000000"`), целые — числа.

#### Scenario: Ключ фикстуры
- **WHEN** загрузка завершена
- **THEN** `GET hw4:features:A:2011-03-01T00:00:00` возвращает JSON с `"client_id": "A"` и восемью признаками
