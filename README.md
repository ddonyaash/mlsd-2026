# MLSD 2026 — сервис

## Сборка

```sh
docker build --tag hw1 .
```

## Запуск

```sh
docker run --publish 8080:8080 hw1
```

Проверка: `curl http://localhost:8080/health` → `{"status": "ok"}`
