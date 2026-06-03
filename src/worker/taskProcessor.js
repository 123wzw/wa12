const { TASK_STATUSES } = require('../queue/taskModel');

const taskHandlers = new Map();

function registerTaskHandler(type, handler) {
  if (typeof handler !== 'function') {
    throw new Error('Handler must be a function');
  }
  taskHandlers.set(type, handler);
  console.log(`Registered task handler for type: ${type}`);
}

function getTaskHandler(type) {
  return taskHandlers.get(type);
}

function hasTaskHandler(type) {
  return taskHandlers.has(type);
}

function getRegisteredTaskTypes() {
  return Array.from(taskHandlers.keys());
}

registerTaskHandler('example', async (task, utils) => {
  utils.log('info', `Processing example task with payload: ${JSON.stringify(task.payload)}`);
  
  await new Promise(resolve => setTimeout(resolve, 2000));
  
  utils.log('info', 'Example task completed');
  
  return {
    message: 'Example task executed successfully',
    input: task.payload,
  };
});

registerTaskHandler('echo', async (task, utils) => {
  utils.log('info', 'Echo task received');
  return task.payload;
});

registerTaskHandler('error_test', async (task, utils) => {
  utils.log('info', 'Error test task starting - will throw error');
  throw new Error('Intentional error for testing');
});

registerTaskHandler('slow_task', async (task, utils) => {
  const duration = task.payload?.duration || 5000;
  utils.log('info', `Slow task starting, will take ${duration}ms`);
  
  for (let i = 0; i < 5; i++) {
    await new Promise(resolve => setTimeout(resolve, duration / 5));
    utils.log('info', `Slow task progress: ${(i + 1) * 20}%`);
  }
  
  utils.log('info', 'Slow task completed');
  return { duration, completed: true };
});

module.exports = {
  registerTaskHandler,
  getTaskHandler,
  hasTaskHandler,
  getRegisteredTaskTypes,
};
