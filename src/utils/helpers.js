const { v4: uuidv4 } = require('uuid');
const crypto = require('crypto');

class Helpers {
  /**
   * Generate a UUID v4
   */
  static generateId() {
    return uuidv4();
  }

  /**
   * Generate a correlation ID for request tracking
   */
  static generateCorrelationId() {
    return uuidv4();
  }

  /**
   * Delay execution (Promise-based setTimeout)
   * @param {number} ms - Milliseconds to delay
   */
  static delay(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  /**
   * Exponential backoff calculation
   * @param {number} attempt - Current attempt number
   * @param {number} baseDelay - Base delay in milliseconds
   * @param {number} maxDelay - Maximum delay in milliseconds
   */
  static exponentialBackoff(attempt, baseDelay = 1000, maxDelay = 30000) {
    const delay = Math.min(baseDelay * Math.pow(2, attempt), maxDelay);
    // Add jitter to prevent thundering herd
    return delay + Math.random() * 100;
  }

  /**
   * Retry a function with exponential backoff
   * @param {Function} fn - Function to retry
   * @param {Object} options - Retry options
   */
  static async retryWithBackoff(fn, options = {}) {
    const {
      maxAttempts = 3,
      baseDelay = 1000,
      maxDelay = 30000,
      onRetry = null,
      shouldRetry = () => true
    } = options;

    let lastError;

    for (let attempt = 0; attempt <= maxAttempts; attempt++) {
      try {
        return await fn();
      } catch (error) {
        lastError = error;

        // Check if we should retry
        if (attempt === maxAttempts || !shouldRetry(error)) {
          throw error;
        }

        // Calculate delay
        const delay = this.exponentialBackoff(attempt, baseDelay, maxDelay);
        
        // Call onRetry callback
        if (onRetry) {
          onRetry(error, attempt, delay);
        }

        console.log(`Retry attempt ${attempt + 1}/${maxAttempts} in ${Math.round(delay)}ms`);
        
        // Wait before retrying
        await this.delay(delay);
      }
    }

    throw lastError;
  }

  /**
   * Deep clone an object
   */
  static deepClone(obj) {
    if (obj === null || typeof obj !== 'object') {
      return obj;
    }

    if (obj instanceof Date) {
      return new Date(obj.getTime());
    }

    if (obj instanceof Array) {
      return obj.map(item => this.deepClone(item));
    }

    if (obj instanceof Map) {
      const clonedMap = new Map();
      obj.forEach((value, key) => {
        clonedMap.set(key, this.deepClone(value));
      });
      return clonedMap;
    }

    if (obj instanceof Set) {
      const clonedSet = new Set();
      obj.forEach(value => {
        clonedSet.add(this.deepClone(value));
      });
      return clonedSet;
    }

    const cloned = {};
    for (const key in obj) {
      if (obj.hasOwnProperty(key)) {
        cloned[key] = this.deepClone(obj[key]);
      }
    }
    return cloned;
  }

  /**
   * Safe JSON parse
   */
  static safeJsonParse(str, fallback = null) {
    try {
      return JSON.parse(str);
    } catch (error) {
      console.error('JSON parse error:', error.message);
      return fallback;
    }
  }

  /**
   * Safe JSON stringify
   */
  static safeJsonStringify(obj, fallback = '{}') {
    try {
      return JSON.stringify(obj);
    } catch (error) {
      console.error('JSON stringify error:', error.message);
      return fallback;
    }
  }

  /**
   * Hash a string using SHA-256
   */
  static hashString(str) {
    return crypto.createHash('sha256').update(str).digest('hex');
  }

  /**
   * Generate a random string
   */
  static randomString(length = 10) {
    const chars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
    let result = '';
    for (let i = 0; i < length; i++) {
      result += chars.charAt(Math.floor(Math.random() * chars.length));
    }
    return result;
  }

  /**
   * Format timestamp to ISO string
   */
  static formatTimestamp(timestamp = Date.now()) {
    return new Date(timestamp).toISOString();
  }

  /**
   * Calculate time difference in human-readable format
   */
  static timeAgo(timestamp) {
    const seconds = Math.floor((Date.now() - timestamp) / 1000);
    
    if (seconds < 60) return `${seconds} seconds ago`;
    if (seconds < 3600) return `${Math.floor(seconds / 60)} minutes ago`;
    if (seconds < 86400) return `${Math.floor(seconds / 3600)} hours ago`;
    return `${Math.floor(seconds / 86400)} days ago`;
  }

  /**
   * Chunk an array into smaller arrays
   */
  static chunkArray(array, size) {
    const chunks = [];
    for (let i = 0; i < array.length; i += size) {
      chunks.push(array.slice(i, i + size));
    }
    return chunks;
  }

  /**
   * Remove undefined and null values from an object
   */
  static cleanObject(obj) {
    const cleaned = {};
    for (const [key, value] of Object.entries(obj)) {
      if (value !== undefined && value !== null) {
        if (typeof value === 'object' && !Array.isArray(value)) {
          const nested = this.cleanObject(value);
          if (Object.keys(nested).length > 0) {
            cleaned[key] = nested;
          }
        } else {
          cleaned[key] = value;
        }
      }
    }
    return cleaned;
  }

  /**
   * Validate email format
   */
  static isValidEmail(email) {
    const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
    return emailRegex.test(email);
  }

  /**
   * Validate UUID format
   */
  static isValidUUID(uuid) {
    const uuidRegex = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
    return uuidRegex.test(uuid);
  }

  /**
   * Calculate percentage
   */
  static percentage(value, total) {
    if (total === 0) return 0;
    return (value / total) * 100;
  }

  /**
   * Round to decimal places
   */
  static roundTo(value, decimalPlaces = 2) {
    const factor = Math.pow(10, decimalPlaces);
    return Math.round(value * factor) / factor;
  }

  /**
   * Generate a slug from a string
   */
  static slugify(str) {
    return str
      .toLowerCase()
      .replace(/[^\w\s-]/g, '')
      .replace(/[\s_-]+/g, '-')
      .replace(/^-+|-+$/g, '');
  }

  /**
   * Truncate string to specified length
   */
  static truncate(str, length = 100, suffix = '...') {
    if (str.length <= length) return str;
    return str.substring(0, length - suffix.length) + suffix;
  }

  /**
   * Merge objects deeply
   */
  static deepMerge(target, ...sources) {
    if (!sources.length) return target;
    
    const source = sources.shift();
    
    if (this.isObject(target) && this.isObject(source)) {
      for (const key in source) {
        if (this.isObject(source[key])) {
          if (!target[key]) Object.assign(target, { [key]: {} });
          this.deepMerge(target[key], source[key]);
        } else if (Array.isArray(source[key])) {
          Object.assign(target, { [key]: source[key] });
        } else {
          Object.assign(target, { [key]: source[key] });
        }
      }
    }
    
    return this.deepMerge(target, ...sources);
  }

  /**
   * Check if value is an object
   */
  static isObject(item) {
    return item && typeof item === 'object' && !Array.isArray(item);
  }

  /**
   * Generate a request ID for logging
   */
  static generateRequestId() {
    return `req_${Date.now()}_${this.randomString(6)}`;
  }

  /**
   * Create a logger with context
   */
  static createLogger(context) {
    return {
      info: (message, data = {}) => {
        console.log(`[${new Date().toISOString()}] [INFO] [${context}]`, message, data);
      },
      error: (message, error = {}) => {
        console.error(`[${new Date().toISOString()}] [ERROR] [${context}]`, message, error);
      },
      warn: (message, data = {}) => {
        console.warn(`[${new Date().toISOString()}] [WARN] [${context}]`, message, data);
      },
      debug: (message, data = {}) => {
        if (process.env.DEBUG === 'true') {
          console.debug(`[${new Date().toISOString()}] [DEBUG] [${context}]`, message, data);
        }
      }
    };
  }

  /**
   * Calculate moving average
   */
  static movingAverage(values, windowSize = 5) {
    if (values.length === 0) return 0;
    const window = values.slice(-windowSize);
    return window.reduce((a, b) => a + b, 0) / window.length;
  }

  /**
   * Calculate median
   */
  static median(values) {
    if (values.length === 0) return 0;
    const sorted = [...values].sort((a, b) => a - b);
    const middle = Math.floor(sorted.length / 2);
    
    if (sorted.length % 2 === 0) {
      return (sorted[middle - 1] + sorted[middle]) / 2;
    }
    
    return sorted[middle];
  }

  /**
   * Calculate standard deviation
   */
  static standardDeviation(values) {
    if (values.length === 0) return 0;
    const avg = values.reduce((a, b) => a + b, 0) / values.length;
    const squareDiffs = values.map(value => Math.pow(value - avg, 2));
    const avgSquareDiff = squareDiffs.reduce((a, b) => a + b, 0) / squareDiffs.length;
    return Math.sqrt(avgSquareDiff);
  }

  /**
   * Parse boolean from string
   */
  static parseBoolean(value, defaultValue = false) {
    if (value === undefined || value === null) return defaultValue;
    if (typeof value === 'boolean') return value;
    return ['true', '1', 'yes', 'y', 'on'].includes(value.toLowerCase());
  }

  /**
   * Get environment variable with default
   */
  static getEnv(key, defaultValue = undefined) {
    const value = process.env[key];
    return value !== undefined ? value : defaultValue;
  }

  /**
   * Mask sensitive data
   */
  static maskSensitiveData(data, fields = ['password', 'token', 'secret', 'apiKey']) {
    const masked = { ...data };
    
    for (const field of fields) {
      if (masked[field]) {
        masked[field] = '******';
      }
    }
    
    return masked;
  }

  /**
   * Calculate time difference between two dates
   */
  static timeDifference(startDate, endDate = new Date()) {
    const diff = endDate.getTime() - startDate.getTime();
    
    const days = Math.floor(diff / (1000 * 60 * 60 * 24));
    const hours = Math.floor((diff % (1000 * 60 * 60 * 24)) / (1000 * 60 * 60));
    const minutes = Math.floor((diff % (1000 * 60 * 60)) / (1000 * 60));
    const seconds = Math.floor((diff % (1000 * 60)) / 1000);
    
    return { days, hours, minutes, seconds };
  }

  /**
   * Generate a unique batch ID
   */
  static generateBatchId(prefix = 'batch') {
    return `${prefix}_${Date.now()}_${this.randomString(4)}`;
  }

  /**
   * Check if running in production
   */
  static isProduction() {
    return process.env.NODE_ENV === 'production';
  }

  /**
   * Check if running in test
   */
  static isTest() {
    return process.env.NODE_ENV === 'test';
  }
}

module.exports = Helpers;