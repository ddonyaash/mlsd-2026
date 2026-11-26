# Runbook HW5: поток транзакций и мониторинг данных

Команды выполняются из каталога `hw5/`. Внутренние ручки доступны через
`docker compose exec`:

```sh
# отчёт и алерты монитора
docker compose exec monitor python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8084/monitor/report').read().decode())"
docker compose exec monitor python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8084/monitor/alerts').read().decode())"
# подтверждение алерта (от лица оператора)
docker compose exec monitor python -c "import urllib.request as u; print(u.urlopen(u.Request('http://127.0.0.1:8084/monitor/alerts/<id>/ack', method='POST', data=b'')).read().decode())"
# статус потока и журнал отказов
docker compose exec stream-worker python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8083/stream/status').read().decode())"
docker compose exec stream-worker python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:8083/stream/rejections?limit=20').read().decode())"
```

## Алерты

| Kind | Severity | Когда открывается | Что означает |
|---|---|---|---|
| `drift` | critical | эталон заморожен (`closed_until >= reference_until`), half L1 по интервалам `order_count_90d` `>= 0.20`, в обоих периодах `>= 200` клиентов | доли интервалов входа разошлись с эталоном. **Это не доказательство падения качества**: в долях нет пар «сохранённая вероятность — исход» |
| `input_quality` | warning | при закрытии окна (успешный `POST /admin/time`, изменивший время): в окне `>= 20` записей и `invalid_events >= 5%` | источник присылает записи с нарушенной схемой |
| `event_conflict` | warning | счётчик `conflicts + requests_conflict` вырос относительно значения при последнем алерте | тот же `event_id` / `request_id` пришёл с другим содержимым |
| `stream_lag` | warning | `oldest_pending_idle_seconds >= 120` по любому из потоков | запись доставлена, но не подтверждена две минуты: пауза, недоступна модель, worker завис |

Пока алерт kind открыт, новые того же kind не создаются. После ack
повторно истинное условие создаёт новый алерт с новым `id`; прежний
остаётся `acknowledged`.

## Реакция

**drift.**
1. Зафиксировать факт: `statistic`, `reference.bins` и `current.bins`, `n` обоих периодов.
2. Проверить, есть ли зрелые метки (`labels.matured`, `quality.by_version.*.status`).
   При `not_assessed` о качестве выводов не делать: дождаться закрытия
   горизонта `[t, t+30)` продвижением `closed_until`.
3. Искать причину в источнике: смена ассортимента или поведения клиентов,
   неполная выгрузка, старение окна (все клиенты ушли в `[0]`, как в
   открытом сценарии `drift`). Модель не переключать только по этому алерту.
4. Подтвердить алерт после разбора. Если условие истинно на следующей проверке, откроется новый.

**input_quality.**
1. `GET /stream/rejections` — найти записи с `reason=invalid_event` и их `id`.
2. Посмотреть исходную запись: `docker compose exec redis redis-cli XRANGE hw5:events <id> <id>`.
3. Исправить источник и подать корректное событие новым `XADD` (с тем же
   `event_id`, если он не был принят). Состояние не править вручную.

**event_conflict.**
1. По журналу отказов (`reason=conflict`) найти `event_id`/`request_id` и обе записи через `XRANGE`.
2. Принятое содержимое не меняется. Новое содержимое подаётся с **новым**
   `event_id` (для заданий — с новым `request_id`).

**stream_lag.**
1. `GET /admin/pause`: если выставлена пауза (`paused_at`), выполнить `POST /admin/resume`.
2. `GET /stream/status`: растёт ли `requests_pending` при `events_pending = 0`.
   Это значит, что задания `ok` ждут модель: проверить
   `docker compose ps model-service mlflow` и логи `model-service`.
3. Если worker не отвечает: `docker compose restart stream-worker`.
   Неподтверждённые записи забираются (`XAUTOCLAIM`), повторная доставка не
   удваивает агрегаты (журнал терминальных исходов).
4. Во время паузы или недоступности модели алерт ожидаем и ложным не считается.

**Отказы, которые нельзя исправить.** `closed_past` необратим: закрытый
день не открывается (`closed_until` монотонен), данные этого дня в
состояние не войдут. Сообщить владельцу источника.

## Эскалация

| Ситуация | Кому | Срок |
|---|---|---|
| `drift` critical, при этом зрелые метки показывают рост log loss или падение ROC-AUC | владелец модели, команда данных | в тот же день |
| `drift` без зрелых меток | команда данных (поиск причины в источнике) | следующий рабочий день; качество оценить после созревания меток |
| `input_quality` или `event_conflict` повторяются после ack | владелец источника событий | в течение 4 часов |
| `stream_lag` дольше 15 минут после resume/restart или задания `ok` не завершаются после восстановления модели | дежурный инженер платформы (Redis, Postgres, model-service) | немедленно |
| потеря записи: `XPENDING` пуст, а `last_*_id` не достигает последней поданной записи | дежурный инженер платформы | немедленно, с выгрузкой `docker compose logs stream-worker` |

Перед эскалацией приложить `GET /monitor/report`, `GET /monitor/alerts`,
`GET /stream/status` и последние отказы из `/stream/rejections`.
