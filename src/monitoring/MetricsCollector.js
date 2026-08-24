class MetricsCollector {
  constructor() {
    this.metrics = new Map();
    this.startTime = Date.now();
    this.eventCounts = new Map();
    this.latencies = new Map();
  }

  increment(metric, value = 1, tags = {}) {
    const key = this.getKey(metric, tags);
    this.metrics.set(key, (this.metrics.get(key) || 0) + value);
  }

  setGauge(metric, value, tags = {}) {
    const key = this.getKey(metric, tags);
    this.metrics.set(key, value);
  }

  recordLatency(metric, duration) {
    if (!this.latencies.has(metric)) {
      this.latencies.set(metric, []);
    }
    this.latencies.get(metric).push(duration);
  }

  recordEvent(eventType) {
    this.eventCounts.set(eventType, (this.eventCounts.get(eventType) || 0) + 1);
  }

  getKey(metric, tags) {
    const tagString = Object.entries(tags)
      .map(([k, v]) => `${k}:${v}`)
      .join(',');
    return tagString ? `${metric}{${tagString}}` : metric;
  }

  getMetrics() {
    const latencyStats = {};
    
    for (const [metric, durations] of this.latencies) {
      if (durations.length === 0) continue;
      
      latencyStats[metric] = {
        count: durations.length,
        avg: this.average(durations),
        min: Math.min(...durations),
        max: Math.max(...durations),
        p50: this.percentile(durations, 50),
        p95: this.percentile(durations, 95),
        p99: this.percentile(durations, 99)
      };
    }

    return {
      uptime: Date.now() - this.startTime,
      memory: process.memoryUsage(),
      eventCounts: Object.fromEntries(this.eventCounts),
      metrics: Object.fromEntries(this.metrics),
      latencies: latencyStats
    };
  }

  average(arr) {
    return arr.reduce((a, b) => a + b, 0) / arr.length;
  }

  percentile(arr, p) {
    const sorted = [...arr].sort((a, b) => a - b);
    const index = Math.ceil((p / 100) * sorted.length) - 1;
    return sorted[index] || 0;
  }
}

module.exports = MetricsCollector;