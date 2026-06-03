const Redis = require('ioredis');
const config = require('./index');

let redisClient = null;
let redisSubscriber = null;

function createRedisClient(options = {}) {
  return new Redis({
    host: config.redis.host,
    port: config.redis.port,
    password: config.redis.password,
    db: config.redis.db,
    ...options,
  });
}

function getRedisClient() {
  if (!redisClient) {
    redisClient = createRedisClient();
    redisClient.on('error', (err) => {
      console.error('Redis Client Error:', err);
    });
    redisClient.on('connect', () => {
      console.log('Redis Client connected');
    });
  }
  return redisClient;
}

function getRedisSubscriber() {
  if (!redisSubscriber) {
    redisSubscriber = createRedisClient();
    redisSubscriber.on('error', (err) => {
      console.error('Redis Subscriber Error:', err);
    });
    redisSubscriber.on('connect', () => {
      console.log('Redis Subscriber connected');
    });
  }
  return redisSubscriber;
}

async function closeRedisConnections() {
  if (redisClient) {
    await redisClient.quit();
    redisClient = null;
  }
  if (redisSubscriber) {
    await redisSubscriber.quit();
    redisSubscriber = null;
  }
}

module.exports = {
  createRedisClient,
  getRedisClient,
  getRedisSubscriber,
  closeRedisConnections,
};
