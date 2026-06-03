require('dotenv').config();
const { getTaskQueue } = require('../queue/taskQueue');
const { getTaskHandler, hasTaskHandler, getRegisteredTaskTypes } = require('./taskProcessor');
const { getCallbackHandler } = require('../queue/callbackHandler');
const { TASK_STATUSES } = require('../queue/taskModel');

class Worker {
  constructor(options = {}) {
    this.taskQueue = getTaskQueue();
    this.callbackHandler = getCallbackHandler();
    this.pollInterval = options.pollInterval || 1000;
    this.isRunning = false;
    this.currentTask = null;
    this.pollTimer = null;
    this.retryTimer = null;
  }

  async start() {
    if (this.isRunning) return;
    
    this.isRunning = true;
    console.log('Worker starting...');
    console.log(`Registered task types: ${getRegisteredTaskTypes().join(', ')}`);
    
    this.pollLoop();
    this.startRetryProcessor();
  }

  async stop() {
    this.isRunning = false;
    
    if (this.pollTimer) {
      clearTimeout(this.pollTimer);
      this.pollTimer = null;
    }
    
    if (this.retryTimer) {
      clearInterval(this.retryTimer);
      this.retryTimer = null;
    }
    
    console.log('Worker stopping...');
  }

  async pollLoop() {
    if (!this.isRunning) return;

    try {
      const task = await this.taskQueue.dequeue();
      
      if (task) {
        await this.processTask(task);
      }
      
      this.pollTimer = setTimeout(() => this.pollLoop(), task ? 0 : this.pollInterval);
    } catch (error) {
      console.error('Error in poll loop:', error);
      this.pollTimer = setTimeout(() => this.pollLoop(), this.pollInterval);
    }
  }

  async processTask(task) {
    this.currentTask = task;
    console.log(`Processing task: ${task.id} (type: ${task.type})`);

    try {
      if (!hasTaskHandler(task.type)) {
        throw new Error(`No handler registered for task type: ${task.type}`);
      }

      const handler = getTaskHandler(task.type);
      
      const utils = {
        log: async (level, message) => {
          await this.taskQueue.addLog(task.id, level, message);
        },
        updateProgress: async (progress) => {
          await this.taskQueue.updateTask(task.id, { progress });
        },
      };

      const result = await handler(task, utils);
      
      const completedTask = await this.taskQueue.completeTask(task.id, result);
      console.log(`Task completed: ${task.id}`);
      
      await this.callbackHandler.onTaskComplete(completedTask);
      
      return completedTask;
    } catch (error) {
      console.error(`Task failed: ${task.id}`, error.message);
      
      const { task: failedTask, shouldRetry } = await this.taskQueue.failTask(task.id, error);
      
      if (!shouldRetry) {
        await this.callbackHandler.onTaskDeadLetter(failedTask);
      } else {
        await this.callbackHandler.onTaskFail(failedTask);
      }
      
      return failedTask;
    } finally {
      this.currentTask = null;
    }
  }

  startRetryProcessor() {
    this.retryTimer = setInterval(async () => {
      try {
        const count = await this.taskQueue.processRetryQueue();
        if (count > 0) {
          console.log(`Requeued ${count} tasks for retry`);
        }
      } catch (error) {
        console.error('Error processing retry queue:', error);
      }
    }, 5000);
  }
}

let workerInstance = null;

function createWorker(options = {}) {
  return new Worker(options);
}

function getWorker() {
  if (!workerInstance) {
    workerInstance = createWorker();
  }
  return workerInstance;
}

if (require.main === module) {
  const worker = getWorker();
  worker.start();
  
  console.log('Worker started. Waiting for tasks...');
  console.log('Press Ctrl+C to stop');
  
  process.on('SIGTERM', async () => {
    await worker.stop();
    const { closeRedisConnections } = require('../config/redis');
    await closeRedisConnections();
    process.exit(0);
  });
  
  process.on('SIGINT', async () => {
    await worker.stop();
    const { closeRedisConnections } = require('../config/redis');
    await closeRedisConnections();
    process.exit(0);
  });
}

module.exports = {
  Worker,
  createWorker,
  getWorker,
};
