const config = require('../config');
const { getTaskQueue } = require('./taskQueue');
const { TASK_STATUSES } = require('./taskModel');

class CallbackHandler {
  constructor() {
    this.taskQueue = getTaskQueue();
    this.timeout = config.task.callbackTimeout;
  }

  async triggerCallback(task) {
    if (!task.callbackUrl) {
      return null;
    }

    const callbackData = {
      taskId: task.id,
      type: task.type,
      status: task.status,
      payload: task.payload,
      result: task.result,
      error: task.error,
      retries: task.retries,
      timestamp: Date.now(),
    };

    try {
      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), this.timeout);

      const response = await fetch(task.callbackUrl, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(callbackData),
        signal: controller.signal,
      });

      clearTimeout(timeoutId);

      if (!response.ok) {
        throw new Error(`Callback failed with status: ${response.status}`);
      }

      await this.taskQueue.addLog(task.id, 'info', `Callback triggered successfully: ${task.callbackUrl}`);
      
      return { success: true };
    } catch (error) {
      await this.taskQueue.addLog(task.id, 'error', `Callback failed: ${error.message}`);
      
      return {
        success: false,
        error: error.message,
      };
    }
  }

  async onTaskComplete(task) {
    return this.triggerCallback(task);
  }

  async onTaskFail(task) {
    return this.triggerCallback(task);
  }

  async onTaskDeadLetter(task) {
    return this.triggerCallback(task);
  }
}

let callbackHandlerInstance = null;

function getCallbackHandler() {
  if (!callbackHandlerInstance) {
    callbackHandlerInstance = new CallbackHandler();
  }
  return callbackHandlerInstance;
}

module.exports = {
  CallbackHandler,
  getCallbackHandler,
};
