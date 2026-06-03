const WebSocket = require('ws');

const RECONNECT_DELAYS = [1000, 2000, 4000, 8000, 16000];

class ResilientWebSocketClient {
  constructor(url, options = {}) {
    this.url = url;
    this.options = {
      maxReconnectAttempts: options.maxReconnectAttempts || 10,
      onMessage: options.onMessage || null,
      onConnect: options.onConnect || null,
      onDisconnect: options.onDisconnect || null,
      onError: options.onError || null,
      onRecoveryStart: options.onRecoveryStart || null,
      onRecoveryEnd: options.onRecoveryEnd || null,
      onSnapshot: options.onSnapshot || null,
    };

    this.ws = null;
    this.lastSeq = 0;
    this.reconnectAttempts = 0;
    this.isManualClose = false;
    this.pendingMessages = [];
    this.receivedSeqs = new Set();
    this.seqBuffer = new Map();
    this.seqBufferMaxSize = 100;
  }

  connect() {
    this.isManualClose = false;
    this._createConnection();
  }

  _createConnection() {
    this.ws = new WebSocket(this.url);

    this.ws.on('open', () => {
      console.log(`[WS] Connected to ${this.url}`);
      this.reconnectAttempts = 0;

      this._sendOrQueue({ action: 'subscribe_all' });

      if (this.lastSeq > 0) {
        this._sendOrQueue({ action: 'recover', lastSeq: this.lastSeq });
      }

      if (this.options.onConnect) {
        this.options.onConnect(this);
      }
    });

    this.ws.on('message', (data) => {
      try {
        const message = JSON.parse(data.toString());
        this._handleMessage(message);
      } catch (error) {
        console.error('[WS] Error parsing message:', error);
      }
    });

    this.ws.on('close', (code, reason) => {
      console.log(`[WS] Disconnected (code: ${code})`);
      
      if (this.options.onDisconnect) {
        this.options.onDisconnect(code, reason);
      }

      if (!this.isManualClose) {
        this._scheduleReconnect();
      }
    });

    this.ws.on('error', (error) => {
      console.error('[WS] Error:', error.message);
      
      if (this.options.onError) {
        this.options.onError(error);
      }
    });
  }

  _handleMessage(message) {
    switch (message.type) {
      case 'connected':
        console.log(`[WS] Server connected, serverSeq: ${message.serverSeq}`);
        break;

      case 'subscribed':
        console.log(`[WS] Subscribed to ${message.channel || message.taskId}, serverSeq: ${message.serverSeq}`);
        break;

      case 'recovery_start':
        console.log(`[WS] Recovery started: ${message.totalMessages} messages from seq ${message.fromSeq} to ${message.toSeq}`);
        if (this.options.onRecoveryStart) {
          this.options.onRecoveryStart(message);
        }
        break;

      case 'recovery_end':
        console.log(`[WS] Recovery ended: ${message.recoveredCount} messages recovered`);
        if (this.options.onRecoveryEnd) {
          this.options.onRecoveryEnd(message);
        }
        break;

      case 'recovery_full':
        console.log(`[WS] Full recovery required (reason: ${message.reason}), oldest available: ${message.oldestAvailableSeq}, requested: ${message.requestedSeq}`);
        break;

      case 'snapshot':
        if (this.options.onSnapshot) {
          this.options.onSnapshot(message.data);
        }
        break;

      case 'snapshot_task':
        if (this.options.onMessage) {
          this.options.onMessage({
            type: 'snapshot_task',
            task: message.task,
          });
        }
        break;

      case 'snapshot_end':
        console.log(`[WS] Snapshot complete, latestSeq: ${message.latestSeq}`);
        if (message.latestSeq) {
          this.lastSeq = message.latestSeq;
        }
        break;

      case 'log':
      case 'status':
        this._processSequencedMessage(message);
        break;

      default:
        if (this.options.onMessage) {
          this.options.onMessage(message);
        }
    }
  }

  _processSequencedMessage(message) {
    if (message.seq == null) {
      if (this.options.onMessage) {
        this.options.onMessage(message);
      }
      return;
    }

    if (this.receivedSeqs.has(message.seq)) {
      return;
    }

    this.receivedSeqs.add(message.seq);
    if (this.receivedSeqs.size > this.seqBufferMaxSize * 2) {
      const toRemove = Array.from(this.receivedSeqs).slice(0, this.seqBufferMaxSize);
      for (const seq of toRemove) {
        this.receivedSeqs.delete(seq);
      }
    }

    this.seqBuffer.set(message.seq, message);
    if (this.seqBuffer.size > this.seqBufferMaxSize) {
      const oldestKey = this.seqBuffer.keys().next().value;
      this.seqBuffer.delete(oldestKey);
    }

    this._deliverOrderedMessages();

    this.lastSeq = message.seq;
    this._sendOrQueue({ action: 'ack', seq: message.seq });
  }

  _deliverOrderedMessages() {
    const sortedSeqs = Array.from(this.seqBuffer.keys()).sort((a, b) => a - b);

    for (const seq of sortedSeqs) {
      const msg = this.seqBuffer.get(seq);
      if (seq <= this.lastSeq - this.seqBufferMaxSize) {
        this.seqBuffer.delete(seq);
        continue;
      }

      if (this.options.onMessage) {
        this.options.onMessage(msg);
      }
      this.seqBuffer.delete(seq);
    }
  }

  _scheduleReconnect() {
    if (this.reconnectAttempts >= this.options.maxReconnectAttempts) {
      console.error(`[WS] Max reconnect attempts (${this.options.maxReconnectAttempts}) reached`);
      return;
    }

    const delayIndex = Math.min(this.reconnectAttempts, RECONNECT_DELAYS.length - 1);
    const delay = RECONNECT_DELAYS[delayIndex];
    const jitter = Math.random() * delay * 0.3;

    console.log(`[WS] Reconnecting in ${Math.round(delay + jitter)}ms (attempt ${this.reconnectAttempts + 1}/${this.options.maxReconnectAttempts})`);

    setTimeout(() => {
      this.reconnectAttempts++;
      this._createConnection();
    }, delay + jitter);
  }

  _sendOrQueue(data) {
    const message = JSON.stringify(data);
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(message);
    } else {
      this.pendingMessages.push(message);
      if (this.pendingMessages.length > 100) {
        this.pendingMessages.shift();
      }
    }
  }

  send(data) {
    this._sendOrQueue(data);
  }

  disconnect() {
    this.isManualClose = true;
    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }
  }

  getLastSeq() {
    return this.lastSeq;
  }
}

if (require.main === module) {
  const client = new ResilientWebSocketClient('ws://localhost:3002', {
    onMessage: (message) => {
      if (message.type === 'log') {
        console.log(`[LOG] [${message.level}] ${message.taskId}: ${message.message} (seq: ${message.seq || 'N/A'})`);
      } else if (message.type === 'status') {
        console.log(`[STATUS] ${message.taskId}: ${message.status} (seq: ${message.seq || 'N/A'})`);
      } else if (message.type === 'snapshot_task') {
        console.log(`[SNAPSHOT] Task ${message.task.id}: ${message.task.status}`);
      } else {
        console.log('[MESSAGE]', message);
      }
    },
    onConnect: () => {
      console.log('[CLIENT] Connected and subscribed');
    },
    onDisconnect: (code) => {
      console.log(`[CLIENT] Disconnected with code ${code}, will auto-reconnect...`);
    },
    onRecoveryStart: (info) => {
      console.log(`[CLIENT] Recovering ${info.totalMessages} missed messages...`);
    },
    onRecoveryEnd: (info) => {
      console.log(`[CLIENT] Recovery complete: ${info.recoveredCount} messages`);
    },
    onSnapshot: (data) => {
      console.log(`[CLIENT] Received state snapshot: ${JSON.stringify(data.counts)}`);
    },
  });

  client.connect();

  process.on('SIGINT', () => {
    console.log('\n[CLIENT] Closing connection...');
    client.disconnect();
    process.exit(0);
  });
}

module.exports = {
  ResilientWebSocketClient,
};
