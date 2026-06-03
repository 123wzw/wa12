require('dotenv').config();
const express = require('express');
const cors = require('cors');
const config = require('../config');
const { getTaskQueue } = require('../queue/taskQueue');

const app = express();
const taskQueue = getTaskQueue();

app.use(cors());
app.use(express.json());

app.post('/api/tasks', async (req, res) => {
  try {
    const { type, payload, priority, callbackUrl, maxRetries, dependencies } = req.body;

    if (!type) {
      return res.status(400).json({
        error: 'Task type is required',
      });
    }

    if (dependencies && !Array.isArray(dependencies)) {
      return res.status(400).json({
        error: 'Dependencies must be an array',
      });
    }

    const task = await taskQueue.enqueue({
      type,
      payload: payload || {},
      priority: priority || 0,
      callbackUrl,
      maxRetries,
      dependencies,
    });

    res.status(201).json({
      message: 'Task enqueued successfully',
      taskId: task.id,
      task,
    });
  } catch (error) {
    console.error('Error enqueuing task:', error);
    
    if (error.name === 'ValidationError') {
      return res.status(400).json({
        error: 'Invalid task dependencies',
        message: error.message,
        cyclePath: error.cyclePath,
      });
    }
    
    res.status(500).json({
      error: 'Failed to enqueue task',
      message: error.message,
    });
  }
});

app.get('/api/tasks/:taskId', async (req, res) => {
  try {
    const { taskId } = req.params;
    const task = await taskQueue.getTask(taskId);

    if (!task) {
      return res.status(404).json({
        error: 'Task not found',
      });
    }

    res.json({ task });
  } catch (error) {
    console.error('Error fetching task:', error);
    res.status(500).json({
      error: 'Failed to fetch task',
      message: error.message,
    });
  }
});

app.get('/api/tasks/:taskId/logs', async (req, res) => {
  try {
    const { taskId } = req.params;
    const task = await taskQueue.getTask(taskId);

    if (!task) {
      return res.status(404).json({
        error: 'Task not found',
      });
    }

    res.json({
      taskId,
      logs: task.logs,
    });
  } catch (error) {
    console.error('Error fetching task logs:', error);
    res.status(500).json({
      error: 'Failed to fetch task logs',
      message: error.message,
    });
  }
});

app.get('/api/tasks/pending', async (req, res) => {
  try {
    const count = parseInt(req.query.count || '10');
    const tasks = await taskQueue.getPendingTasks(count);

    res.json({
      count: tasks.length,
      tasks,
    });
  } catch (error) {
    console.error('Error fetching pending tasks:', error);
    res.status(500).json({
      error: 'Failed to fetch pending tasks',
      message: error.message,
    });
  }
});

app.get('/api/tasks/waiting', async (req, res) => {
  try {
    const count = parseInt(req.query.count || '10');
    const tasks = await taskQueue.getWaitingTasks(count);

    res.json({
      count: tasks.length,
      tasks,
    });
  } catch (error) {
    console.error('Error fetching waiting tasks:', error);
    res.status(500).json({
      error: 'Failed to fetch waiting tasks',
      message: error.message,
    });
  }
});

app.get('/api/tasks/dead-letter', async (req, res) => {
  try {
    const count = parseInt(req.query.count || '10');
    const tasks = await taskQueue.getDeadLetterTasks(count);

    res.json({
      count: tasks.length,
      tasks,
    });
  } catch (error) {
    console.error('Error fetching dead letter tasks:', error);
    res.status(500).json({
      error: 'Failed to fetch dead letter tasks',
      message: error.message,
    });
  }
});

app.post('/api/tasks/:taskId/requeue', async (req, res) => {
  try {
    const { taskId } = req.params;
    const success = await taskQueue.requeueDeadLetterTask(taskId);

    if (!success) {
      return res.status(400).json({
        error: 'Failed to requeue task. Task may not exist or not in dead letter queue.',
      });
    }

    res.json({
      message: 'Task requeued successfully',
      taskId,
    });
  } catch (error) {
    console.error('Error requeuing task:', error);
    res.status(500).json({
      error: 'Failed to requeue task',
      message: error.message,
    });
  }
});

app.get('/api/stats', async (req, res) => {
  try {
    const counts = await taskQueue.getTaskCounts();

    res.json({
      timestamp: Date.now(),
      counts,
    });
  } catch (error) {
    console.error('Error fetching stats:', error);
    res.status(500).json({
      error: 'Failed to fetch stats',
      message: error.message,
    });
  }
});

app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    service: 'task-queue-api',
    timestamp: Date.now(),
  });
});

const server = app.listen(config.api.port, () => {
  console.log(`API Server running on port ${config.api.port}`);
  console.log(`Health check: http://localhost:${config.api.port}/health`);
  console.log(`API Docs: POST /api/tasks, GET /api/tasks/:id, GET /api/stats`);
});

process.on('SIGTERM', async () => {
  console.log('SIGTERM received, shutting down gracefully');
  server.close(async () => {
    const { closeRedisConnections } = require('../config/redis');
    await closeRedisConnections();
    process.exit(0);
  });
});

process.on('SIGINT', async () => {
  console.log('SIGINT received, shutting down gracefully');
  server.close(async () => {
    const { closeRedisConnections } = require('../config/redis');
    await closeRedisConnections();
    process.exit(0);
  });
});

module.exports = app;
