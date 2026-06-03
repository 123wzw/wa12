class MessageBuffer {
  constructor(maxSize = 1000) {
    this._maxSize = maxSize;
    this._buffer = [];
  }

  push(message) {
    if (this._buffer.length >= this._maxSize) {
      this._buffer.shift();
    }
    this._buffer.push(message);
  }

  getSince(sinceSeq) {
    if (sinceSeq == null) {
      return [...this._buffer];
    }

    const result = [];
    for (const msg of this._buffer) {
      if (msg.seq > sinceSeq) {
        result.push(msg);
      }
    }
    return result;
  }

  getLatestSeq() {
    if (this._buffer.length === 0) {
      return 0;
    }
    return this._buffer[this._buffer.length - 1].seq;
  }

  getOldestSeq() {
    if (this._buffer.length === 0) {
      return 0;
    }
    return this._buffer[0].seq;
  }

  canRecoverFrom(sinceSeq) {
    if (sinceSeq == null) {
      return true;
    }
    if (this._buffer.length === 0) {
      return sinceSeq === 0;
    }
    return sinceSeq >= this.getOldestSeq() - 1;
  }

  clear() {
    this._buffer = [];
  }

  get size() {
    return this._buffer.length;
  }
}

let messageBufferInstance = null;

function getMessageBuffer() {
  if (!messageBufferInstance) {
    messageBufferInstance = new MessageBuffer();
  }
  return messageBufferInstance;
}

module.exports = {
  MessageBuffer,
  getMessageBuffer,
};
