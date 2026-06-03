require('dotenv').config();

module.exports = {
  redis: {
    host: process.env.REDIS_HOST || 'localhost',
    port: parseInt(process.env.REDIS_PORT || '6379'),
    password: process.env.REDIS_PASSWORD || undefined,
    db: parseInt(process.env.REDIS_DB || '0'),
  },
  api: {
    port: parseInt(process.env.API_PORT || '3000'),
  },
  monitor: {
    port: parseInt(process.env.MONITOR_PORT || '3001'),
    wsPort: parseInt(process.env.WS_PORT || '3002'),
  },
  task: {
    maxRetries: parseInt(process.env.TASK_MAX_RETRIES || '3'),
    retryDelay: parseInt(process.env.TASK_RETRY_DELAY || '5000'),
    deadLetterQueue: process.env.DEAD_LETTER_QUEUE || 'dead_letter_queue',
    callbackTimeout: parseInt(process.env.CALLBACK_TIMEOUT || '10000'),
  },
  queues: {
    main: 'task_queue',
    retry: 'retry_queue',
    deadLetter: 'dead_letter_queue',
    wait: 'wait_queue',
  },
};
