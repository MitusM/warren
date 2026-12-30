const { nanoid } = require('nanoid');
const BaseApp = require('./BaseApp');
const RabbitApp = require('./RabbitApp');
const Response = require('./Response');
const Server = require('./Server');
const { isRpcAction, parseRabbitMessage } = require('./utils');
const debug = require('./utils/debug')('micromq-microservice');

class MicroService extends BaseApp {
  constructor(options) {
    super(options);

    this._requests = new Map();

    if (options.microservices && options.microservices.length) {
      this._microservices = options.microservices.reduce((object, name) => ({
        ...object,
        [name]: new RabbitApp({
          rabbit: options.rabbit,
          name,
        }),
      }), {});
    }
  }

  async _startConsumers() {
    if (this._consumersStarting) {
      return;
    }

    this._consumersStarting = true;

    try {
      await this._ensureConsumers();
    } finally {
      this._consumersStarting = false;
    }

    this._consumersReady = true;
  }

  /**
   * Идемпотентная регистрация consumer'ов на ТЕКУЩЕМ соединении:
   * своя очередь запросов (name:requests) + очереди ответов пиров
   * (queuePidName). Безопасно вызывать повторно после реконнекта:
   * каждый consumer регистрируется не чаще одного раза на соединение.
   */
  async _ensureConsumers() {
    const requestsChannel = await this.createRequestsChannel();

    debug(() => `starting to consume ${this.requestsQueueName}`);

    // prepare responses channel before consume
    await this.createResponsesChannel();

    if (this._consumeRegisteredOn !== this.connection) {
      requestsChannel.consume(this.requestsQueueName, async (message) => {
        const json = parseRabbitMessage(message);

        if (!json) {
          requestsChannel.ack(message);

          return;
        }

        const { requestId, queue, ...request } = json;

        const responsesChannel = await this.createResponsesChannel();
        const response = new Response(responsesChannel, queue, requestId);

        request.app = this;
        response.app = this;

        if (isRpcAction(request)) {
          await this._actions.handle(request, response);
        } else {
          await this._next(request, response);
        }

        requestsChannel.ack(message);
      });

      this._consumeRegisteredOn = this.connection;
    }

    for (const microservice of Object.values(this._microservices || {})) {
      // reuse current microservice connection
      if (microservice.connection !== this.connection) {
        microservice.connection = this.connection;
      }

      if (microservice._pidConsumeOn === this.connection) {
        continue;
      }

      const [channel] = await Promise.all([
        microservice.createChannelByPid({
          autoDelete: true,
        }),

        // prepare requests channel for this.ask
        microservice.createRequestsChannel(),
      ]);

      channel.consume(microservice.queuePidName, (message) => {
        const json = parseRabbitMessage(message);

        if (!json) {
          channel.ack(message);

          return;
        }

        const { response, statusCode, requestId } = json;
        const { resolve } = this._requests.get(requestId);

        resolve({ status: statusCode, response });

        this._requests.delete(requestId);
        channel.ack(message);
      });

      microservice._pidConsumeOn = this.connection;
    }
  }

  async ask(name, query) {
    if (!this._consumersReady) {
      await this._startConsumers();
    }

    const microservice = this._microservices[name];

    if (!microservice) {
      throw new Error(`Microservice ${name} not found`);
    }

    let resolve;
    const requestId = nanoid();
    const promise = new Promise(r => (resolve = r));

    this._requests.set(requestId, { resolve });

    const channel = await microservice.createRequestsChannel();

    await channel.sendToQueue(microservice.requestsQueueName, Buffer.from(JSON.stringify({
      ...query,
      requestId,
      queue: microservice.queuePidName,
    })));

    return promise;
  }

  listen(port) {
    const server = new Server();

    server.all('(.*)', async (req, res) => {
      req.app = this;
      res.app = this;

      await this._next(req, res);
    });

    return server.createServer(port);
  }

  async start() {
    await this._ensureConsumers();

    // Само-восстановление после обрыва соединения с брокером: RabbitApp
    // пересоздаёт соединение, но каналы и consumer'ы (name:requests и
    // очереди ответов пиров) остались на мёртвом соединении. Сбрасываем
    // кэш каналов и регистрируем consumer'ов заново.
    this.onReconnect(() => {
      this.requestsChannel = null;
      this.responsesChannel = null;
      this.pidChannel = null;

      Object.values(this._microservices || {}).forEach((microservice) => {
        microservice.requestsChannel = null;
        microservice.responsesChannel = null;
        microservice.pidChannel = null;
      });

      this._ensureConsumers().catch((err) => {
        debug(() => `re-consume failed: ${err && err.message}`);
      });
    });
  }
}

module.exports = MicroService;
