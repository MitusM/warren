# Changelog

Все заметные изменения проекта warren (наследник micromq).

## [4.0.0] — 2026-12-30

### Ребрендинг
- Пакет переименован: `micromq` → **`@frt/warren`**.
- Repository/bugs/homepage → `MitusM/warren`.
- `engines.node: >=18`.

### Перенос из форка (3.0.2 → накопленные фиксы)
- **self-heal consumer'ов** — идемпотентная перерегистрация consumer'ов и сброс каналов при обрыве соединения с RabbitMQ (`onReconnect`). Лечит «Timed out» при живом брокере (потеря consumer'ов). (5c7bcb6)
- **Реконнект с retry** — `_connectWithRetry`: до 10 попыток с exponential backoff вместо падения процесса; обработчики `unhandledRejection`/`uncaughtException` в Gateway. (93fed8e)
- **Бинарные ответы** — контракт `{ __frtBase64, contentType }`: МС отдаёт base64, Gateway декодирует в Buffer и пишет байты клиенту (для OG-превью и файлов). (ad57cf4)
- **Multipart-guard** — Gateway не потребляет multipart-body в prepareRequest. (84b8fe3)
- **RPC-actions** — фикс `ReferenceError` на неизвестном action; маршрутизация `server.action`/`server.meta`. (0898c8a)
- **Фиксы ответов** — не ронять процесс на ответе МС без тела и на urlencoded-теле; express-session через gateway-прокси. (0966816, 0c8926f, 354f8a2)
- Обновление зависимостей и починка после npm update. (354f8a2)

## [3.0.2] — оригинальный micromq (bifot)

Последний upstream-релиз заброшенного репозитория. Полная история форка сохранена в git.
