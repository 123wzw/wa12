const { v4: uuidv4 } = require('uuid');

const TASK_STATUSES = {
  PENDING: 'pending',
  PROCESSING: 'processing',
  COMPLETED: 'completed',
  FAILED: 'failed',
  RETRYING: 'retrying',
  DEAD_LETTER: 'dead_letter',
  WAITING: 'waiting',
};

function createTask({ type, payload, priority = 0, callbackUrl = null, maxRetries = null, dependencies = [] }) {
  const now = Date.now();
  return {
    id: uuidv4(),
    type,
    payload,
    priority,
    callbackUrl,
    maxRetries,
    dependencies: Array.isArray(dependencies) ? dependencies : [],
    status: dependencies && dependencies.length > 0 ? TASK_STATUSES.WAITING : TASK_STATUSES.PENDING,
    retries: 0,
    createdAt: now,
    updatedAt: now,
    startedAt: null,
    completedAt: null,
    logs: [],
    result: null,
    error: null,
  };
}

function updateTaskStatus(task, status, additionalData = {}) {
  return {
    ...task,
    status,
    updatedAt: Date.now(),
    ...additionalData,
  };
}

function addTaskLog(task, level, message) {
  const log = {
    timestamp: Date.now(),
    level,
    message,
  };
  return {
    ...task,
    logs: [...task.logs, log],
    updatedAt: Date.now(),
  };
}

module.exports = {
  TASK_STATUSES,
  createTask,
  updateTaskStatus,
  addTaskLog,
};
