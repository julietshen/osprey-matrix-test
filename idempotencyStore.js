// idempotencyStore.js
const IORedis = require('ioredis');
const NodeCache = require('node-cache');

class IdempotencyStore {
  constructor() {
    this.redisUrl = process.env.REDIS_URL || null;
    this.logger = console;
    if (this.redisUrl) {
      this.redis = new IORedis(this.redisUrl);
      this.redis.on('error', (e) => this.logger.warn('Redis error', e.message));
    } else {
      this.cache = new NodeCache({ stdTTL: 60 * 60 * 24 }); // 24h default
    }
  }

  async hasTxn(txnId) {
    if (!txnId) return false;
    if (this.redis) {
      const v = await this.redis.get(`txn:${txnId}`);
      return !!v;
    } else {
      return !!this.cache.get(`txn:${txnId}`);
    }
  }

  async markTxn(txnId, ttlSeconds = 3600) {
    if (!txnId) return;
    if (this.redis) {
      await this.redis.set(`txn:${txnId}`, '1', 'EX', ttlSeconds);
    } else {
      this.cache.set(`txn:${txnId}`, '1', ttlSeconds);
    }
  }
}

module.exports = IdempotencyStore;
