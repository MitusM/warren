const amqplib = require('amqplib');
const debug = require('./utils/debug')('micromq-rabbit');

class RabbitApp {
  constructor(options) {
    this.options = options;

    this.requestsQueueName = `${this.options.name}:requests`;
    this.responsesQueueName = `${this.options.name}:responses`;
  }

  set connection(connection) {
    this._connection = connection;
  }

  get connection() {
    return this._connection;
  }

  get queuePidName() {
    return `${this.responsesQueueName}-${process.pid}`;
  }

  async createConnection() {
    if (this.connection) {
      return this.connection;
    }

    // Если соединение уже устанавливается другим вызовом — ждём его,
    // иначе при параллельных вызовах утекают дубли соединений.
    if (this._connecting) {
      return this._connecting;
    }

    this._connecting = this._connectWithRetry();

    try {
      this.connection = await this._connecting;
    } finally {
      this._connecting = null;
    }

    const onDrop = () => {
      this.connection = null;

      // Каналы привязаны к умершему соединению: сбрасываем кэш, чтобы
      // при следующем использовании они пересоздались на новом соединении.
      this.requestsChannel = null;
      this.responsesChannel = null;
      this.pidChannel = null;

      // Не роняем процесс: реконнект в фоне, ошибку только логируем.
      // После успешного реконнекта даём шанс перерегистрировать
      // consumer'ов — их подписки живут на каналах старого соединения
      // и не переживают обрыв (иначе МС молча перестаёт отвечать,
      // сообщения копятся в очереди, gateway отдаёт «Timed out»).
      this.createConnection()
        .then(() => this._runReconnectCallbacks())
        .catch((err) => {
          debug(() => `reconnect failed: ${err && err.message}`);
        });
    };

    ['error', 'close'].forEach((event) => {
      this.connection.on(event, onDrop);
    });

    return this.connection;
  }

  /**
   * Колбэки, вызываемые после каждого успешного переподключения к брокеру.
   * Используется, чтобы перерегистрировать consumer'ов (подписки живут
   * на каналах старого соединения и не переживают обрыв).
   */
  onReconnect(callback) {
    if (!this._reconnectCallbacks) {
      this._reconnectCallbacks = [];
    }

    this._reconnectCallbacks.push(callback);
  }

  _runReconnectCallbacks() {
    (this._reconnectCallbacks || []).forEach((callback) => {
      try {
        callback();
      } catch (err) {
        debug(() => `reconnect callback failed: ${err && err.message}`);
      }
    });
  }

  /**
   * Устанавливает соединение с ретраями и экспоненциальным backoff.
   * Нужно, потому что брокер (Docker micromq-rabbit) может быть ещё не
   * готов к handshake в момент старта стека: amqplib падал с
   * «Socket closed abruptly during opening handshake», и это уходило
   * unhandled rejection'ом, роняя Gateway. Ждём брокер, а не умираем.
   */
  async _connectWithRetry() {
    const attempts = Number(process.env.RABBIT_CONNECT_RETRIES || 10);
    const baseDelay = Number(process.env.RABBIT_CONNECT_RETRY_DELAY || 500);

    let lastError;

    for (let attempt = 1; attempt <= attempts; attempt += 1) {
      try {
        debug(() => `creating connection (attempt ${attempt}/${attempts})`);

        return await amqplib.connect(this.options.rabbit.url);
      } catch (err) {
        lastError = err;

        // Последняя попытка — не ждём впустую.
        if (attempt === attempts) {
          break;
        }

        // 0.5s, 1s, 2s, 4s... но не дольше 5s.
        const delay = Math.min(baseDelay * 2 ** (attempt - 1), 5000);

        debug(() => `connect failed (${err && err.message}), retry in ${delay}ms`);

        await new Promise((resolve) => setTimeout(resolve, delay));
      }
    }

    throw lastError;
  }

  async createChannel(queueName, options) {
    const connection = await this.createConnection();
    const channel = await connection.createChannel();

    debug(() => `creating channel and asserting to ${queueName} queue`);

    if (queueName) {
      await channel.assertQueue(queueName, options);
    }

    return channel;
  }

  async createResponsesChannel() {
    if (!this.responsesChannel) {
      this.responsesChannel = await this.createChannel(this.responsesQueueName);
    }

    return this.responsesChannel;
  }

  async createRequestsChannel() {
    if (!this.requestsChannel) {
      this.requestsChannel = await this.createChannel(this.requestsQueueName);
    }

    return this.requestsChannel;
  }

  async createChannelByPid(options) {
    if (!this.pidChannel) {
      this.pidChannel = await this.createChannel(this.queuePidName, options);
    }

    return this.pidChannel;
  }
}

module.exports = RabbitApp;
