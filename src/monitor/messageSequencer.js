class MessageSequencer {
  constructor() {
    this._counter = 0n;
  }

  next() {
    this._counter += 1n;
    return Number(this._counter);
  }

  current() {
    return Number(this._counter);
  }

  wrap(message) {
    const seq = this.next();
    return {
      seq,
      ...message,
    };
  }
}

let sequencerInstance = null;

function getMessageSequencer() {
  if (!sequencerInstance) {
    sequencerInstance = new MessageSequencer();
  }
  return sequencerInstance;
}

module.exports = {
  MessageSequencer,
  getMessageSequencer,
};
