## ADDED Requirements

### Requirement: Отбор покупок
Расчёт SHALL учитывать только строки с непустым `customer_id`, `quantity > 0`, `unit_price > 0`
и номером заказа, не начинающимся с `C` (без учёта регистра).

#### Scenario: Отмена исключается
- WHEN номер заказа равен `C12345`
- THEN строка не влияет на признаки клиента

#### Scenario: Пустое описание
- WHEN у строки пустое `description`, но остальные условия выполнены
- THEN строка учитывается в признаках

### Requirement: Признаки клиента
Для каждого клиента SHALL быть рассчитаны `order_count` (число различных `invoice_id`, long),
`total_amount` (сумма `quantity × unit_price`, decimal(20,6)) и `average_order_amount`
(`total_amount / order_count`, decimal(20,2), округление half even).

#### Scenario: Округление среднего чека
- WHEN сумма покупок клиента равна 2.010000 при двух заказах
- THEN `average_order_amount` равен 1.00

#### Scenario: Одна строка на клиента
- WHEN признаки записаны в Parquet
- THEN в файле нет NULL и повторяющихся `customer_id`

### Requirement: Хранение результата
Признаки SHALL храниться в Parquet в `s3://hw2/features/` и в Redis по ключам
`hw2:customer:<customer_id>`; `order_count` в JSON — число, суммы — строки с 6 и 2 знаками.

#### Scenario: Повторный запуск
- WHEN DAG запускается повторно
- THEN старые части Parquet и устаревшие ключи Redis удалены, суммы не накапливаются

### Requirement: Воспроизводимый запуск
Проект SHALL запускаться командой `docker compose up --build --wait` из `hw2/` без ручной настройки.

#### Scenario: Запуск DAG
- WHEN DAG `online_retail_features` запущен вручную
- THEN четыре обязательные задачи выполняются по порядку и каждый запуск создаёт новое Spark-приложение
