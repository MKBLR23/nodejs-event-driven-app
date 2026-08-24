const { Queue, Worker } = require('bullmq');
const IORedis = require('ioredis');
const EventEmitter = require('events');

class QueueManager extends EventEmitter {
  constructor(config) {
    super();
    this.config = config;
    this.connection = null;
    this.queues = new Map();
    this.workers = new Map();
  }

  async connect() {
    this.connection = new IORedis({
      host: this.config.host,
      port: this.config.port,
      maxRetriesPerRequest: null,
      enableReadyCheck: false,
      retryStrategy: (times) => {
        return Math.min(times * 50, 2000);
      }
    });

    this.connection.on('connect', () => {
      console.log('✅ Redis connected');
      this.emit('redis-connected');
    });

    this.connection.on('error', (error) => {
      console.error('Redis error:', error);
      this.emit('redis-error', error);
    });

    return this;
  }

  createQueue(name, options = {}) {
    if (this.queues.has(name)) {
      return this.queues.get(name);
    }

    const queue = new Queue(name, {
      connection: this.connection,
      defaultJobOptions: {
        attempts: options.attempts || 3,
        backoff: {
          type: 'exponential',
          delay: options.backoffDelay || 1000
        },
        removeOnComplete: options.removeOnComplete || 100,
        removeOnFail: options.removeOnFail || 500,
        timeout: options.timeout || 30000
      }
    });

    this.queues.set(name, queue);

    return queue;
  }

  async addJob(queueName, jobName, data, options = {}) {
    const queue = this.createQueue(queueName);
    
    const job = await queue.add(jobName, data, {
      jobId: options.jobId,
      priority: options.priority,
      delay: options.delay,
      repeat: options.repeat,
      attempts: options.attempts,
      backoff: options.backoff
    });

    this.emit('job-added', {
      queue: queueName,
      jobName,
      jobId: job.id
    });

    return job;
  }

  registerWorker(queueName, processor, options = {}) {
    if (this.workers.has(queueName)) {
      return this.workers.get(queueName);
    }

    const worker = new Worker(queueName, async (job) => {
      const startTime = Date.now();
      
      try {
        // Execute processor
        const result = await processor(job);
        
        // Emit success
        this.emit('job-completed', {
          queue: queueName,
          jobId: job.id,
          duration: Date.now() - startTime
        });
        
        return result;
      } catch (error) {
        // Emit failure
        this.emit('job-failed', {
          queue: queueName,
          jobId: job.id,
          error: error.message,
          attempts: job.attemptsMade
        });
        
        throw error;
      }
    }, {
      connection: this.connection,
      concurrency: options.concurrency || 5,
      limiter: options.limiter
    });

    worker.on('completed', (job) => {
      console.log(`✅ Job ${job.id} completed in ${queueName}`);
    });

    worker.on('failed', (job, error) => {
      console.error(`❌ Job ${job.id} failed in ${queueName}:`, error.message);
      
      // Check if should move to DLQ
      if (job.attemptsMade >= (job.opts.attempts || 3)) {
        this.moveToDeadLetter(queueName, job, error);
      }
    });

    this.workers.set(queueName, worker);
    return worker;
  }

  async moveToDeadLetter(queueName, job, error) {
    const dlq = this.createQueue('dead-letter-queue');
    
    await dlq.add('failed-job', {
      originalQueue: queueName,
      originalJob: {
        name: job.name,
        data: job.data,
        id: job.id
      },
      error: {
        message: error.message,
        stack: error.stack
      },
      attempts: job.attemptsMade,
      failedAt: Date.now()
    });
    
    console.log(`📦 Moved job ${job.id} to dead-letter-queue`);
    this.emit('dead-letter', { queueName, jobId: job.id });
  }

  async getQueueMetrics() {
    const metrics = {};
    
    for (const [name, queue] of this.queues) {
      const counts = await queue.getJobCounts(
        'wait',
        'active',
        'completed',
        'failed',
        'delayed',
        'paused'
      );

      metrics[name] = {
        waiting: counts.wait,
        active: counts.active,
        completed: counts.completed,
        failed: counts.failed,
        delayed: counts.delayed,
        paused: counts.paused
      };
    }
    
    return metrics;
  }

  async pauseAll() {
    for (const [name, queue] of this.queues) {
      await queue.pause();
      console.log(`⏸️ Paused queue: ${name}`);
    }
  }

  async resumeAll() {
    for (const [name, queue] of this.queues) {
      await queue.resume();
      console.log(`▶️ Resumed queue: ${name}`);
    }
  }

  async close() {
    // Close all workers
    for (const [name, worker] of this.workers) {
      await worker.close();
      console.log(`✅ Closed worker: ${name}`);
    }
    
    this.workers.clear();

    // Close all queues
    for (const [name, queue] of this.queues) {
      await queue.close();
      console.log(`✅ Closed queue: ${name}`);
    }
    
    this.queues.clear();

    // Close Redis connection
    if (this.connection) {
      await this.connection.quit();
      console.log('✅ Redis connection closed');
    }
  }
}

module.exports = QueueManager;
