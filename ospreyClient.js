// ospreyClient.js
const axios = require('axios');

class OspreyClient {
  constructor(baseUrl, token, opts = {}) {
    this.baseUrl = baseUrl;
    this.token = token;
    this.logger = opts.logger || console;
    this.metrics = opts.metrics || {};
    this.maxRetries = opts.maxRetries || 3;
  }

  async sendEvent(event) {
    const url = this.baseUrl;
    const headers = {
      'Authorization': `Bearer ${this.token}`,
      'Content-Type': 'application/json'
    };

    let attempt = 0;
    let lastErr;
    while (attempt <= this.maxRetries) {
      try {
        const t0 = Date.now();
        const res = await axios.post(url, event, { headers, timeout: 8000 });
        const took = (Date.now() - t0) / 1000.0;
        if (this.metrics && this.metrics.ospreyRequestDuration) {
          this.metrics.ospreyRequestDuration.observe(took);
        }
        if (res.status >= 200 && res.status < 300) {
          return res.data;
        } else {
          lastErr = new Error(`Bad status ${res.status}`);
          this.logger.warn('Osprey returned non-2xx', res.status);
        }
      } catch (err) {
        lastErr = err;
        this.logger.warn('Osprey request failed attempt', attempt, err.message);
      }
      attempt++;
      // Exponential backoff
      await new Promise(r => setTimeout(r, 200 * Math.pow(2, attempt)));
    }
    throw lastErr || new Error('Osprey send failed');
  }
}

module.exports = OspreyClient;
