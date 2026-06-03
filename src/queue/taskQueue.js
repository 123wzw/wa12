const { getRedisClient } = require('../config/redis');
const config = require('../config');
const { TASK_STATUSES, createTask, updateTaskStatus, addTaskLog } = require('./taskModel');
const { validateTaskDependencies } = require('./dagValidator');

const TASK_STORAGE_PREFIX = 'task:';
const LOG_CHANNEL = 'task_logs';
const STATUS_CHANNEL = 'task_status';
const DEPENDENTS_KEY = 'task_dependents:';

class TaskQueue {
  constructor() {
    this.redis = getRedisClient();
  }

  async enqueue(taskData) {
    const task = createTask(taskData);
    const taskKey = `${TASK_STORAGE_PREFIX}${task.id}`;
    
    const dependencies = task.dependencies || [];
    
    if (dependencies.length > 0) {
      const validation = await validateTaskDependencies(
        { id: task.id, dependencies },
        this.getTask.bind(this)
      );
      
      if (!validation.valid) {
        const error = new Error(validation.error);
        error.cyclePath = validation.cyclePath;
        error.name = 'ValidationError';
        throw error;
      }

      for (const depId of dependencies) {
        const depKey = `${DEPENDENTS_KEY}${depId}`;
        await this.redis.sadd(depKey, task.id);
      }
    }

    const hasUnmetDeps = await this._hasUnmetDependencies(task);
    const targetQueue = hasUnmetDeps ? config.queues.wait : config.queues.main;
    const finalStatus = hasUnmetDeps ? TASK_STATUSES.WAITING : TASK_STATUSES.PENDING;
    
    task.status = finalStatus;

    await this.redis
      .multi()
      .set(taskKey, JSON.stringify(task))
      .zadd(targetQueue, task.priority, task.id)
      .exec();

    await this.publishStatus(task);
    
    if (hasUnmetDeps) {
      await this.addLog(task.id, 'info', `Task ${task.id} waiting for dependencies: ${dependencies.join(', ')}`);
    } else {
      await this.addLog(task.id, 'info', `Task ${task.id} enqueued with type: ${task.type}`);
    }

    return task;
  }

  async _hasUnmetDependencies(task) {
    const dependencies = task.dependencies || [];
    if (dependencies.length === 0) return false;

    for (const depId of dependencies) {
      const depTask = await this.getTask(depId);
      if (!depTask || depTask.status !== TASK_STATUSES.COMPLETED) {
        return true;
      }
    }
    return false;
  }

  async dequeue() {
    const result = await this.redis.zpopmax(config.queues.main);
    if (!result || result.length === 0) {
      return null;
    }

    const taskId = result[0];
    const taskKey = `${TASK_STORAGE_PREFIX}${taskId}`;
    const taskData = await this.redis.get(taskKey);
    
    if (!taskData) {
      return null;
    }

    const task = JSON.parse(taskData);
    const updatedTask = updateTaskStatus(task, TASK_STATUSES.PROCESSING, {
      startedAt: Date.now(),
    });

    await this.redis.set(taskKey, JSON.stringify(updatedTask));
    await this.publishStatus(updatedTask);
    await this.addLog(taskId, 'info', `Task ${taskId} started processing`);

    return updatedTask;
  }

  async getTask(taskId) {
    const taskKey = `${TASK_STORAGE_PREFIX}${taskId}`;
    const taskData = await this.redis.get(taskKey);
    return taskData ? JSON.parse(taskData) : null;
  }

  async updateTask(taskId, updates) {
    const taskKey = `${TASK_STORAGE_PREFIX}${taskId}`;
    const taskData = await this.redis.get(taskKey);
    
    if (!taskData) {
      return null;
    }

    const task = JSON.parse(taskData);
    const updatedTask = {
      ...task,
      ...updates,
      updatedAt: Date.now(),
    };

    await this.redis.set(taskKey, JSON.stringify(updatedTask));
    await this.publishStatus(updatedTask);

    return updatedTask;
  }

  async completeTask(taskId, result) {
    const task = await this.getTask(taskId);
    if (!task) return null;

    const updatedTask = updateTaskStatus(task, TASK_STATUSES.COMPLETED, {
      completedAt: Date.now(),
      result,
    });

    const taskKey = `${TASK_STORAGE_PREFIX}${taskId}`;
    await this.redis.set(taskKey, JSON.stringify(updatedTask));
    
    await this.publishStatus(updatedTask);
    await this.addLog(taskId, 'info', `Task ${taskId} completed successfully`);

    await this._checkAndUnlockDependents(taskId);

    return updatedTask;
  }

  async _checkAndUnlockDependents(completedTaskId) {
    const depKey = `${DEPENDENTS_KEY}${completedTaskId}`;
    const dependents = await this.redis.smembers(depKey);

    if (dependents.length === 0) {
      return;
    }

    const unlocked = [];
    
    for (const depTaskId of dependents) {
      const depTask = await this.getTask(depTaskId);
      if (!depTask) continue;

      const hasUnmetDeps = await this._hasUnmetDependencies(depTask);
      
      if (!hasUnmetDeps) {
        const updatedTask = updateTaskStatus(depTask, TASK_STATUSES.PENDING);
        
        const taskKey = `${TASK_STORAGE_PREFIX}${depTaskId}`;
        
        await this.redis
          .multi()
          .zrem(config.queues.wait, depTaskId)
          .zadd(config.queues.main, depTask.priority, depTaskId)
          .set(taskKey, JSON.stringify(updatedTask))
          .exec();

        await this.publishStatus(updatedTask);
        await this.addLog(depTaskId, 'info', `All dependencies satisfied, task moved to main queue`);
        
        unlocked.push(depTaskId);
      }
    }

    for (const unlockedId of unlocked) {
      await this.redis.srem(depKey, unlockedId);
    }

    return unlocked;
  }

  async failTask(taskId, error) {
    const task = await this.getTask(taskId);
    if (!task) return null;

    const maxRetries = task.maxRetries ?? config.task.maxRetries;
    const shouldRetry = task.retries < maxRetries;

    let updatedTask;
    
    if (shouldRetry) {
      updatedTask = updateTaskStatus(task, TASK_STATUSES.RETRYING, {
        retries: task.retries + 1,
        error: error.message || String(error),
      });

      await this.addLog(taskId, 'warn', `Task ${taskId} failed, retry ${updatedTask.retries}/${maxRetries}`);
      
      const retryTime = Date.now() + config.task.retryDelay;
      await this.redis.zadd(config.queues.retry, retryTime, taskId);
    } else {
      updatedTask = updateTaskStatus(task, TASK_STATUSES.DEAD_LETTER, {
        error: error.message || String(error),
      });

      await this.addLog(taskId, 'error', `Task ${taskId} failed permanently, moved to dead letter queue`);
      
      await this.redis
        .multi()
        .zadd(config.queues.deadLetter, Date.now(), taskId)
        .exec();
    }

    const taskKey = `${TASK_STORAGE_PREFIX}${taskId}`;
    await this.redis.set(taskKey, JSON.stringify(updatedTask));
    await this.publishStatus(updatedTask);

    return { task: updatedTask, shouldRetry };
  }

  async addLog(taskId, level, message) {
    const task = await this.getTask(taskId);
    if (!task) return;

    const updatedTask = addTaskLog(task, level, message);
    const taskKey = `${TASK_STORAGE_PREFIX}${taskId}`;
    await this.redis.set(taskKey, JSON.stringify(updatedTask));

    await this.redis.publish(LOG_CHANNEL, JSON.stringify({
      taskId,
      timestamp: Date.now(),
      level,
      message,
    }));
  }

  async publishStatus(task) {
    await this.redis.publish(STATUS_CHANNEL, JSON.stringify({
      taskId: task.id,
      status: task.status,
      updatedAt: task.updatedAt,
      type: task.type,
    }));
  }

  async getPendingTasks(count = 10) {
    const taskIds = await this.redis.zrevrange(config.queues.main, 0, count - 1);
    return this.getTasksByIds(taskIds);
  }

  async getWaitingTasks(count = 10) {
    const taskIds = await this.redis.zrevrange(config.queues.wait, 0, count - 1);
    return this.getTasksByIds(taskIds);
  }

  async getDeadLetterTasks(count = 10) {
    const taskIds = await this.redis.zrevrange(config.queues.deadLetter, 0, count - 1);
    return this.getTasksByIds(taskIds);
  }

  async getTasksByIds(taskIds) {
    if (taskIds.length === 0) return [];
    
    const keys = taskIds.map(id => `${TASK_STORAGE_PREFIX}${id}`);
    const taskDataList = await this.redis.mget(keys);
    
    return taskDataList
      .filter(data => data !== null)
      .map(data => JSON.parse(data));
  }

  async processRetryQueue() {
    const now = Date.now();
    const results = await this.redis.zrangebyscore(config.queues.retry, '-inf', now);
    
    if (results.length === 0) return 0;

    const pipeline = this.redis.pipeline();
    
    for (const taskId of results) {
      pipeline.zrem(config.queues.retry, taskId);
      pipeline.zadd(config.queues.main, 0, taskId);
    }

    await pipeline.exec();
    
    for (const taskId of results) {
      const task = await this.getTask(taskId);
      if (task) {
        await this.addLog(taskId, 'info', `Task ${taskId} requeued for retry`);
      }
    }

    return results.length;
  }

  async requeueDeadLetterTask(taskId) {
    const task = await this.getTask(taskId);
    if (!task || task.status !== TASK_STATUSES.DEAD_LETTER) {
      return false;
    }

    const updatedTask = updateTaskStatus(task, TASK_STATUSES.PENDING, {
      retries: 0,
      error: null,
    });

    const taskKey = `${TASK_STORAGE_PREFIX}${taskId}`;
    
    await this.redis
      .multi()
      .zrem(config.queues.deadLetter, taskId)
      .zadd(config.queues.main, task.priority, taskId)
      .set(taskKey, JSON.stringify(updatedTask))
      .exec();

    await this.publishStatus(updatedTask);
    await this.addLog(taskId, 'info', `Task ${taskId} requeued from dead letter queue`);

    return true;
  }

  async getTaskCounts() {
    const [pending, waiting, retry, deadLetter] = await Promise.all([
      this.redis.zcard(config.queues.main),
      this.redis.zcard(config.queues.wait),
      this.redis.zcard(config.queues.retry),
      this.redis.zcard(config.queues.deadLetter),
    ]);

    return {
      pending,
      waiting,
      retry,
      deadLetter,
    };
  }
}

let taskQueueInstance = null;

function getTaskQueue() {
  if (!taskQueueInstance) {
    taskQueueInstance = new TaskQueue();
  }
  return taskQueueInstance;
}

module.exports = {
  TaskQueue,
  getTaskQueue,
  LOG_CHANNEL,
  STATUS_CHANNEL,
};
