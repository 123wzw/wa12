require('dotenv').config();
const WebSocket = require('ws');
const express = require('express');
const http = require('http');
const cors = require('cors');
const config = require('../config');
const { getRedisSubscriber } = require('../config/redis');
const { LOG_CHANNEL, STATUS_CHANNEL, getTaskQueue } = require('../queue/taskQueue');
const { getMessageSequencer } = require('./messageSequencer');
const { getMessageBuffer } = require('./messageBuffer');

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const subscribers = new Set();
const taskSubscriptions = new Map();

const sequencer = getMessageSequencer();
const messageBuffer = getMessageBuffer();

const clientMeta = new WeakMap();

function getClientMeta(ws) {
  if (!clientMeta.has(ws)) {
    clientMeta.set(ws, {
      lastSeq: 0,
      subscribedTaskIds: new Set(),
      isGlobalSubscribed: false,
      connectedAt: Date.now(),
    });
  }
  return clientMeta.get(ws);
}

function broadcastMessage(message) {
  const wrapped = sequencer.wrap(message);
  messageBuffer.push(wrapped);

  const data = JSON.stringify(wrapped);

  for (const client of subscribers) {
    if (client.readyState === WebSocket.OPEN) {
      const meta = getClientMeta(client);
      if (meta.isGlobalSubscribed) {
        client.send(data);
      }
    }
  }

  if (message.taskId) {
    const clients = taskSubscriptions.get(message.taskId);
    if (clients) {
      for (const client of clients) {
        if (client.readyState === WebSocket.OPEN) {
          const meta = getClientMeta(client);
          if (!meta.isGlobalSubscribed) {
            client.send(data);
          }
        }
      }
    }
  }

  return wrapped;
}

async function recoverClientState(ws, lastSeq) {
  const meta = getClientMeta(ws);

  if (lastSeq != null && lastSeq > 0) {
    const canRecover = messageBuffer.canRecoverFrom(lastSeq);
    
    if (canRecover) {
      const missedMessages = messageBuffer.getSince(lastSeq);
      
      if (missedMessages.length > 0) {
        ws.send(JSON.stringify({
          type: 'recovery_start',
          totalMessages: missedMessages.length,
          fromSeq: lastSeq,
          toSeq: messageBuffer.getLatestSeq(),
        }));

        for (const msg of missedMessages) {
          if (ws.readyState !== WebSocket.OPEN) break;
          ws.send(JSON.stringify(msg));
        }

        ws.send(JSON.stringify({
          type: 'recovery_end',
          recoveredCount: missedMessages.length,
          latestSeq: messageBuffer.getLatestSeq(),
        }));

        meta.lastSeq = messageBuffer.getLatestSeq();
      }
    } else {
      ws.send(JSON.stringify({
        type: 'recovery_full',
        reason: 'buffer_gap',
        oldestAvailableSeq: messageBuffer.getOldestSeq(),
        requestedSeq: lastSeq,
      }));

      await sendFullStateSnapshot(ws);
      meta.lastSeq = messageBuffer.getLatestSeq();
    }
  } else {
    await sendFullStateSnapshot(ws);
    meta.lastSeq = messageBuffer.getLatestSeq();
  }
}

async function sendFullStateSnapshot(ws) {
  const taskQueue = getTaskQueue();

  try {
    const counts = await taskQueue.getTaskCounts();
    
    ws.send(JSON.stringify({
      type: 'snapshot',
      seq: sequencer.current(),
      data: {
        counts,
        timestamp: Date.now(),
      },
    }));

    const pendingTasks = await taskQueue.getPendingTasks(50);
    for (const task of pendingTasks) {
      if (ws.readyState !== WebSocket.OPEN) break;
      ws.send(JSON.stringify({
        type: 'snapshot_task',
        seq: sequencer.current(),
        task,
      }));
    }

    const deadLetterTasks = await taskQueue.getDeadLetterTasks(50);
    for (const task of deadLetterTasks) {
      if (ws.readyState !== WebSocket.OPEN) break;
      ws.send(JSON.stringify({
        type: 'snapshot_task',
        seq: sequencer.current(),
        task,
      }));
    }

    ws.send(JSON.stringify({
      type: 'snapshot_end',
      seq: sequencer.current(),
      latestSeq: messageBuffer.getLatestSeq(),
    }));
  } catch (error) {
    console.error('Error sending full state snapshot:', error);
    ws.send(JSON.stringify({
      type: 'error',
      message: 'Failed to recover state',
    }));
  }
}

function handleConnection(ws) {
  console.log('New WebSocket client connected');
  const meta = getClientMeta(ws);
  subscribers.add(ws);

  ws.on('message', async (message) => {
    try {
      const data = JSON.parse(message);
      await handleClientMessage(ws, data);
    } catch (error) {
      console.error('Error parsing message:', error);
      ws.send(JSON.stringify({
        type: 'error',
        message: 'Invalid message format',
      }));
    }
  });

  ws.on('close', () => {
    console.log('WebSocket client disconnected');
    subscribers.delete(ws);
    
    for (const [taskId, clients] of taskSubscriptions.entries()) {
      clients.delete(ws);
      if (clients.size === 0) {
        taskSubscriptions.delete(taskId);
      }
    }

    clientMeta.delete(ws);
  });

  ws.on('error', (error) => {
    console.error('WebSocket error:', error);
  });

  ws.send(JSON.stringify({
    type: 'connected',
    message: 'Connected to task monitor',
    timestamp: Date.now(),
    serverSeq: messageBuffer.getLatestSeq(),
  }));
}

async function handleClientMessage(ws, data) {
  const { action, taskId, lastSeq } = data;
  const meta = getClientMeta(ws);

  switch (action) {
    case 'subscribe_task':
      if (taskId) {
        subscribeToTask(ws, taskId);
      }
      break;
    case 'unsubscribe_task':
      if (taskId) {
        unsubscribeFromTask(ws, taskId);
      }
      break;
    case 'subscribe_all':
      meta.isGlobalSubscribed = true;
      subscribers.add(ws);
      ws.send(JSON.stringify({
        type: 'subscribed',
        channel: 'all',
        timestamp: Date.now(),
        serverSeq: messageBuffer.getLatestSeq(),
      }));
      break;
    case 'unsubscribe_all':
      meta.isGlobalSubscribed = false;
      ws.send(JSON.stringify({
        type: 'unsubscribed',
        channel: 'all',
        timestamp: Date.now(),
      }));
      break;
    case 'recover':
      await recoverClientState(ws, lastSeq != null ? lastSeq : meta.lastSeq);
      break;
    case 'ack':
      if (data.seq != null) {
        meta.lastSeq = data.seq;
      }
      break;
    default:
      ws.send(JSON.stringify({
        type: 'error',
        message: `Unknown action: ${action}`,
      }));
  }
}

function subscribeToTask(ws, taskId) {
  const meta = getClientMeta(ws);
  
  if (!taskSubscriptions.has(taskId)) {
    taskSubscriptions.set(taskId, new Set());
  }
  taskSubscriptions.get(taskId).add(ws);
  meta.subscribedTaskIds.add(taskId);
  
  ws.send(JSON.stringify({
    type: 'subscribed',
    taskId,
    timestamp: Date.now(),
    serverSeq: messageBuffer.getLatestSeq(),
  }));
}

function unsubscribeFromTask(ws, taskId) {
  const meta = getClientMeta(ws);
  
  const clients = taskSubscriptions.get(taskId);
  if (clients) {
    clients.delete(ws);
    if (clients.size === 0) {
      taskSubscriptions.delete(taskId);
    }
  }
  meta.subscribedTaskIds.delete(taskId);
  
  ws.send(JSON.stringify({
    type: 'unsubscribed',
    taskId,
    timestamp: Date.now(),
  }));
}

function setupRedisSubscriptions() {
  const subscriber = getRedisSubscriber();

  subscriber.subscribe(LOG_CHANNEL, (err, count) => {
    if (err) {
      console.error('Failed to subscribe to log channel:', err);
    } else {
      console.log(`Subscribed to log channel (${count} subscriptions)`);
    }
  });

  subscriber.subscribe(STATUS_CHANNEL, (err, count) => {
    if (err) {
      console.error('Failed to subscribe to status channel:', err);
    } else {
      console.log(`Subscribed to status channel (${count} subscriptions)`);
    }
  });

  subscriber.on('message', (channel, message) => {
    try {
      const data = JSON.parse(message);
      
      if (channel === LOG_CHANNEL) {
        broadcastMessage({
          type: 'log',
          taskId: data.taskId,
          timestamp: data.timestamp,
          level: data.level,
          message: data.message,
        });
      } else if (channel === STATUS_CHANNEL) {
        broadcastMessage({
          type: 'status',
          taskId: data.taskId,
          status: data.status,
          updatedAt: data.updatedAt,
          taskType: data.type,
        });
      }
    } catch (error) {
      console.error('Error processing Redis message:', error);
    }
  });
}

app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    service: 'task-monitor',
    connectedClients: subscribers.size,
    taskSubscriptions: taskSubscriptions.size,
    bufferStats: {
      size: messageBuffer.size,
      oldestSeq: messageBuffer.getOldestSeq(),
      latestSeq: messageBuffer.getLatestSeq(),
    },
    timestamp: Date.now(),
  });
});

app.get('/api/stats', async (req, res) => {
  try {
    const taskQueue = getTaskQueue();
    const counts = await taskQueue.getTaskCounts();

    res.json({
      timestamp: Date.now(),
      connectedClients: subscribers.size,
      taskSubscriptions: taskSubscriptions.size,
      bufferStats: {
        size: messageBuffer.size,
        oldestSeq: messageBuffer.getOldestSeq(),
        latestSeq: messageBuffer.getLatestSeq(),
      },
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

wss.on('connection', handleConnection);

server.listen(config.monitor.wsPort, () => {
  console.log(`Monitor WebSocket server running on port ${config.monitor.wsPort}`);
  console.log(`Health check: http://localhost:${config.monitor.wsPort}/health`);
  console.log(`WebSocket: ws://localhost:${config.monitor.wsPort}`);
  setupRedisSubscriptions();
});

process.on('SIGTERM', async () => {
  console.log('SIGTERM received, shutting down gracefully');
  wss.close();
  server.close(async () => {
    const { closeRedisConnections } = require('../config/redis');
    await closeRedisConnections();
    process.exit(0);
  });
});

process.on('SIGINT', async () => {
  console.log('SIGINT received, shutting down gracefully');
  wss.close();
  server.close(async () => {
    const { closeRedisConnections } = require('../config/redis');
    await closeRedisConnections();
    process.exit(0);
  });
});

module.exports = {
  wss,
  server,
  broadcastMessage,
  recoverClientState,
};
