// matrixClient.js
const { MatrixClient, SimpleFsStorageProvider, LogService } = require('matrix-bot-sdk');

class MatrixWrapper {
  constructor(homeserverUrl, accessToken, opts = {}) {
    this.logger = opts.logger || console;
    if (!homeserverUrl || !accessToken) {
      this.logger.warn('Matrix client missing homeserver or token; action methods will fail');
    }
    this.homeserverUrl = homeserverUrl;
    this.accessToken = accessToken;
    // Use in-memory storage (stateless). For long-lived bots, persist storage.
    this.client = new MatrixClient(homeserverUrl, accessToken);
  }

  async sendMessage(roomId, content) {
    if (!this.client) throw new Error('Matrix client not configured');
    // content should be a full content object, e.g. { msgtype: 'm.notice', body: '...' }
    return this.client.sendMessage(roomId, content);
  }

  async redactEvent(roomId, eventId, reason) {
    if (!this.client) throw new Error('Matrix client not configured');
    // client.redactEvent(roomId, eventId, reason)
    return this.client.redactEvent(roomId, eventId, reason || '');
  }

  async setRoomState(roomId, stateType, stateKey, content) {
    if (!this.client) throw new Error('Matrix client not configured');
    // stateKey can be '' for default
    return this.client.sendStateEvent(roomId, stateType, stateKey || '', content);
  }
}

module.exports = MatrixWrapper;
