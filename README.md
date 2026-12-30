# warren 🐇

**Microservice framework on Node.js + RabbitMQ (AMQP).** HTTP-gateway + RPC-шина между микросервисами, express-совместимые middleware, встроенный Prometheus.

Warren — «кроличья нора» (и сеть нор): микросервисы живут в своих норах и общаются через общего кролика — RabbitMQ.

> Наследник заброшенного [micromq](https://github.com/bifot/micromq) (последний релиз — 7 лет назад). Форк перерос оригинал: добавлены реконнект с retry, self-heal consumer'ов, бинарные ответы, RPC-actions, защита от multipart-body. **Это не форк-витрина, это наш рабочий фреймворк** — на нём крутится cloudFRT/arcana.

## Возможности

- **Gateway** — единая точка входа: HTTP → RPC-запросы в очереди RabbitMQ → ответ.
- **MicroService** — приём RPC-запросов из очередей, экспресс-подобные маршруты и middleware.
- **Self-heal реконнект** — при обрыве соединения с RabbitMQ каналы сбрасываются, consumer'ы идемпотентно перерегистрируются, RPC продолжает работать без ручного рестарта (фикс потери consumer'ов → «Timed out»).
- **Retry подключения** — до 10 попыток с exponential backoff вместо падения процесса при недоступном брокере.
- **Бинарные ответы** — МС отдаёт PNG/файл как `{ __frtBase64, contentType }`, Gateway декодирует в Buffer и отдаёт байты клиенту.
- **RPC-actions** — вызов «действий» МС без HTTP-маршрута: `app.ask(name, { server: { action, meta } })`.
- **Prometheus** — встроенный `/metrics` (prom-client).
- **Express-интеграция** — `gateway.middleware()` встраивается в express-приложение.

## Install

```sh
# пока не опубликован в npm — подключаем из GitHub по тегу:
npm i @frt/warren@github:MitusM/warren#v4.0.0
# после публикации:
npm i @frt/warren
```

## Быстрый старт

### Gateway

```js
const Gateway = require('@frt/warren/gateway');

const gateway = new Gateway({
  microservices: ['users', 'orders'],
  rabbit: {
    url: 'amqp://localhost:5672',
  },
  requests: {
    timeout: 5000,
  },
});

// RPC-action (вызывается микросервисами через ask)
gateway.action('increase_balance', async (meta, res) => {
  if (!meta.amount || Number.isNaN(+meta.amount)) {
    res.status(400);
    res.json({ error: 'Bad data' });
    return;
  }
  await Users.updateOne({ userId: meta.userId }, { $inc: { balance: meta.amount } });
  res.json({ ok: true });
});

// HTTP-маршрут: делегирование в МС
gateway.post('/deposit', (req, res) => {
  res.delegate('users', { action: 'increase_balance', meta: { userId: 1, amount: 500 } });
});

gateway.listen(3000);
```

### MicroService

```js
const MicroMQ = require('@frt/warren'); // src/MicroService.js

const app = new MicroMQ({
  microservice: 'users',
  microservices: ['balances'], // кого можно спрашивать
  rabbit: { url: 'amqp://localhost:5672' },
});

// RPC-action
app.action('increase_balance', async (meta, res) => {
  await Users.updateOne({ userId: meta.userId }, { $inc: { balance: meta.amount } });
  res.json({ ok: true });
});

// спросить другой МС
app.get('/users/me/info', async (req, res) => {
  const { response } = await app.ask('balances', {
    server: { action: 'new_deposit', meta: { amount: 250 } },
  });
  res.json({ id: req.params.id, balance: response.amount });
});

app.start();
```

### Бинарный ответ (например, OG-превью)

```js
app.get('/preview/:id', async (req, res) => {
  const png = await renderPreview(req.params.id); // Buffer
  res.json({
    __frtBase64: png.toString('base64'),
    contentType: 'image/png',
  });
});
```

## API

### Gateway (`@frt/warren/gateway`)

- `.constructor({ microservices, rabbit: { url }, requests: { timeout } })`
- `.action(name | string[], handler(meta, res))` — RPC-действие
- `.on(name, handler)` / `.emit(name, ...args)` — события приложения
- `.enablePrometheus([endpoint], [credentials])` — метрики (`/metrics` по умолчанию)
- `.use(...middlewares)`, `.all/get/post/put/patch/delete(path, ...middlewares)` — маршруты
- `.middleware()` — express-совместимый middleware
- `.listen(port)`

### MicroService (`@frt/warren`)

- `.constructor({ microservice, microservices[], rabbit: { url } })`
- `.action(name, handler(meta, res))` — RPC-действие
- `.ask(name, { path|server, method, query, params, body })` → `{ status, response }`
- `.enablePrometheus([endpoint], [credentials])`
- `.use(...)`, `.all/get/post/put/patch/delete(...)`
- `.listen(port)` — для тестов; `.start()` — обычный запуск

## Tests

Тесты используют имена очередей `users`/`balances` — **только на отдельном RabbitMQ**
(на живом брокере они конфликтуют с прод-микросервисами):

```sh
$ docker run -d --name warren-test-rabbit -p 5673:5672 rabbitmq:3
$ RABBIT_URL=amqp://localhost:5673 node tests/apps/users.js &
$ RABBIT_URL=amqp://localhost:5673 node tests/apps/balances.js &
$ RABBIT_URL=amqp://localhost:5673 PORT=3000 node tests/apps/gateway.js &
$ PORT=3000 npm test
```

В CI (GitHub Actions) RabbitMQ поднимается отдельным docker-сервисом автоматически.

## Отличия от micromq (история)

| Версия | Что добавлено |
|---|---|
| 4.0.0 | Ребрендинг: `@frt/warren`; канон для cloudFRT/arcana |
| 3.0.2+ (форк) | self-heal consumer'ов после обрыва (5c7bcb6); retry подключения с backoff (93fed8e); бинарные ответы `__frtBase64` (ad57cf4); защита от multipart в prepareRequest (84b8fe3); express-session через gateway; фиксы RPC-actions и urlencoded-тел |

## License

Apache-2.0 (унаследована от micromq, LICENSE.md).
