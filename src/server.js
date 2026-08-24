const express = require('express');
const http = require('http');
const path = require('path');
const config = require('./config');
const EventBus = require('./event-bus/EventBus');
const QueueManager = require('./queue/QueueManager');
const EventValidator = require('./validation/EventValidator');
const MetricsCollector = require('./monitoring/MetricsCollector');

// Services
const OrderService = require('./services/OrderService');
const PaymentService = require('./services/PaymentService');
const InventoryService = require('./services/InventoryService');
const NotificationService = require('./services/NotificationService');
const RealtimeService = require('./services/RealtimeService');

// Processors
const StreamProcessor = require('./processors/StreamProcessor');
const QueueProcessors = require('./processors/QueueProcessors');

// Utils
const Helpers = require('./utils/helpers');

class Application {
  constructor() {
    this.app = express();
    this.server = http.createServer(this.app);
    
    // Initialize logger
    this.logger = Helpers.createLogger('app');
    
    // Generate application ID
    this.appId = Helpers.generateId();
    this.startTime = Date.now();
    
    // Initialize components
    this.eventBus = new EventBus(config.kafka);
    this.queueManager = new QueueManager(config.redis);
    this.validator = new EventValidator();
    this.metrics = new MetricsCollector();
    
    // Track initialization state
    this.isInitialized = false;
    this.isShuttingDown = false;
    
    // Setup middleware first
    this.setupMiddleware();
    
    // Setup routes immediately (before initialize)
    this.setupBasicRoutes();
  }

  setupMiddleware() {
    // Request ID and correlation ID middleware
    this.app.use((req, res, next) => {
      req.requestId = Helpers.generateRequestId();
      req.correlationId = req.headers['x-correlation-id'] || Helpers.generateCorrelationId();
      req.startTime = Date.now();
      
      // Set response headers for tracking
      res.setHeader('X-Request-ID', req.requestId);
      res.setHeader('X-Correlation-ID', req.correlationId);
      
      next();
    });

    // Body parsing middleware
    this.app.use(express.json({ limit: '10mb' }));
    this.app.use(express.urlencoded({ extended: true, limit: '10mb' }));
    
    // Request logging middleware
    this.app.use((req, res, next) => {
      const start = Date.now();
      
      res.on('finish', () => {
        const duration = Date.now() - start;
        this.metrics.recordLatency('http.request', duration);
        this.metrics.increment('http.requests', 1, {
          method: req.method,
          path: req.path,
          status: res.statusCode
        });
      });
      
      next();
    });
  }

  setupBasicRoutes() {
    const dashboardPath = path.join(__dirname, 'public');

    this.app.use('/dashboard-assets', express.static(dashboardPath));

    this.app.get('/dashboard', (req, res) => {
      res.sendFile(path.join(dashboardPath, 'dashboard.html'));
    });

    // Health check endpoint (available immediately)
    this.app.get('/health', (req, res) => {
      const healthStatus = {
        status: this.isInitialized ? 'healthy' : 'initializing',
        timestamp: Date.now(),
        uptime: process.uptime(),
        appId: this.appId,
        services: this.services ? Object.keys(this.services) : []
      };
      
      res.status(this.isInitialized ? 200 : 503).json(healthStatus);
    });

    // Metrics endpoint (available immediately)
    this.app.get('/metrics', async (req, res) => {
      try {
        const queueMetrics = this.queueManager.connection ? 
          await this.queueManager.getQueueMetrics() : {};
        
        const metrics = this.metrics.getMetrics();
        
        res.json({
          app: {
            id: this.appId,
            uptime: process.uptime(),
            startTime: this.startTime,
            environment: process.env.NODE_ENV || 'development',
            initialized: this.isInitialized
          },
          ...metrics,
          queues: queueMetrics,
          websocketClients: this.services?.realtimeService?.getConnectedClients() || [],
          streamAnalytics: this.services?.streamProcessor?.getAnalytics() || {}
        });
      } catch (error) {
        this.logger.error('Failed to get metrics', { error: error.message });
        res.status(500).json({
          status: 'error',
          message: 'Failed to collect metrics',
          error: error.message
        });
      }
    });

    // Root endpoint
    this.app.get('/', (req, res) => {
      res.json({
        name: 'Event-Driven E-Commerce API',
        version: '1.0.0',
        status: this.isInitialized ? 'ready' : 'initializing',
        endpoints: {
          health: '/health',
          metrics: '/metrics',
          orders: '/api/orders',
          inventory: '/api/inventory',
          dashboard: '/dashboard',
          websocket: 'ws://localhost:' + config.port
        }
      });
    });
  }

  async initialize() {
    if (this.isInitialized) {
      this.logger.warn('Application already initialized');
      return this;
    }

    this.logger.info('Starting Event-Driven E-Commerce Application...', {
      appId: this.appId,
      environment: process.env.NODE_ENV || 'development',
      nodeVersion: process.version
    });
    
    try {
      // Connect to infrastructure with retry
      await Helpers.retryWithBackoff(
        async () => {
          await this.eventBus.connect();
        },
        {
          maxAttempts: 3,
          baseDelay: 2000,
          onRetry: (error, attempt, delay) => {
            this.logger.warn(`Retrying Kafka connection (attempt ${attempt + 1}/3)`, {
              error: error.message,
              delay: `${delay}ms`
            });
          }
        }
      );
      
      // Connect to Redis
      this.queueManager.connect();
      
      // Initialize services
      this.logger.info('Initializing services...');
      
      const realtimeService = new RealtimeService(this.server);
      const orderService = new OrderService(this.eventBus, this.queueManager, this.validator);
      const paymentService = new PaymentService(this.eventBus, this.queueManager);
      const inventoryService = new InventoryService(this.eventBus, this.queueManager);
      const notificationService = new NotificationService(
        this.eventBus, 
        this.queueManager, 
        realtimeService
      );
      
      // Initialize processors
      const streamProcessor = new StreamProcessor(this.eventBus);
      const queueProcessors = new QueueProcessors(
        this.queueManager, 
        this.eventBus, 
        this.metrics
      );
      
      // Store references
      this.services = {
        orderService,
        paymentService,
        inventoryService,
        notificationService,
        realtimeService,
        streamProcessor,
        queueProcessors
      };
      
      // Setup API routes
      this.setupApiRoutes();
      
      // Set up event monitoring
      this.setupEventMonitoring();
      
      // Setup error handling (after all routes)
      this.setupErrorHandling();
      
      // Setup graceful shutdown
      this.setupGracefulShutdown();
      
      this.isInitialized = true;
      
      this.logger.info('Application initialized successfully', {
        appId: this.appId,
        initializationTime: Helpers.timeAgo(this.startTime)
      });
      
      return this;
      
    } catch (error) {
      this.logger.error('Failed to initialize application', {
        error: error.message,
        stack: error.stack
      });
      throw error;
    }
  }

  setupApiRoutes() {
    if (!this.services) {
      this.logger.error('Services not initialized');
      return;
    }

    const { orderService, inventoryService, realtimeService, streamProcessor } = this.services;
    
    // API routes
    this.app.use('/api', orderService.getRouter());
    
    // Inventory routes
    this.app.get('/api/inventory', (req, res) => {
      const inventory = inventoryService.getInventory();
      
      res.json({
        data: inventory,
        count: Object.keys(inventory).length,
        timestamp: Date.now()
      });
    });
    
    // WebSocket info endpoint
    this.app.get('/api/ws-info', (req, res) => {
      res.json({
        connectedClients: realtimeService.getConnectedClients(),
        totalConnections: realtimeService.getConnectedClients().length
      });
    });

    this.logger.info('API routes setup completed');
  }

  setupErrorHandling() {
    // 404 handler (must be after all routes)
    this.app.use((req, res, next) => {
      const error = new Error(`Route not found: ${req.method} ${req.path}`);
      error.status = 404;
      next(error);
    });

    // Global error handler (must be last)
    this.app.use((err, req, res, next) => {
      const errorId = Helpers.generateId();
      
      // Log error
      this.logger.error('Unhandled error', {
        errorId,
        message: err.message,
        stack: err.stack,
        requestId: req.requestId,
        correlationId: req.correlationId,
        path: req.path,
        method: req.method
      });
      
      // Record error metric
      this.metrics.increment('errors', 1, {
        type: err.name || 'unknown',
        path: req.path
      });
      
      // Send error response
      const statusCode = err.status || 500;
      res.status(statusCode).json({
        status: 'error',
        errorId,
        message: err.message || 'Internal server error',
        correlationId: req.correlationId,
        timestamp: Date.now()
      });
    });
  }

  setupEventMonitoring() {
    // Monitor published events
    this.eventBus.on('event-published', ({ topic, event }) => {
      this.metrics.recordEvent(event.type);
      this.metrics.increment('events.published', 1, { topic });

      this.services?.realtimeService?.broadcast({
        type: 'event-published',
        topic,
        event,
        timestamp: Date.now()
      });
      
      this.logger.debug('Event published', {
        topic,
        type: event.type,
        id: event.id
      });
    });
    
    // Monitor message processing
    this.eventBus.on('message-processed', ({ topic, success, duration }) => {
      this.metrics.recordLatency('message.processing', duration);
      this.metrics.increment('messages.processed', 1, { 
        topic, 
        success: success ? 'true' : 'false' 
      });
      
      if (!success) {
        this.logger.warn('Message processing failed', { topic });
      }

      this.services?.realtimeService?.broadcast({
        type: 'message-processed',
        topic,
        success,
        duration,
        timestamp: Date.now()
      });
    });

    this.queueManager.on('job-added', ({ queue, jobName, jobId }) => {
      this.services?.realtimeService?.broadcast({
        type: 'job-added',
        queue,
        jobName,
        jobId,
        timestamp: Date.now()
      });
    });
    
    // Monitor queue jobs
    this.queueManager.on('job-completed', ({ queue, jobId, duration }) => {
      this.metrics.recordLatency('job.processing', duration);
      this.metrics.increment('jobs.completed', 1, { queue });

      this.services?.realtimeService?.broadcast({
        type: 'job-completed',
        queue,
        jobId,
        duration,
        timestamp: Date.now()
      });
    });
    
    this.queueManager.on('job-failed', ({ queue, jobId, error, attempts }) => {
      this.metrics.increment('jobs.failed', 1, { queue });
      this.logger.warn('Job failed', { queue, jobId, error, attempts });

      this.services?.realtimeService?.broadcast({
        type: 'job-failed',
        queue,
        jobId,
        error,
        attempts,
        timestamp: Date.now()
      });
    });
    
    this.queueManager.on('dead-letter', ({ queueName, jobId }) => {
      this.metrics.increment('jobs.dead_letter', 1, { queue: queueName });
      this.logger.warn('Job moved to dead letter queue', { queueName, jobId });
    });
  }

  setupGracefulShutdown() {
    const shutdown = async (signal) => {
      if (this.isShuttingDown) {
        this.logger.warn('Shutdown already in progress');
        return;
      }
      
      this.isShuttingDown = true;
      
      this.logger.info(`${signal} received. Starting graceful shutdown...`, {
        signal,
        uptime: process.uptime()
      });
      
      // Force exit after 30 seconds
      const forceExit = setTimeout(() => {
        this.logger.error('Forced exit after timeout');
        process.exit(1);
      }, 30000);
      
      try {
        // Stop accepting new connections
        await new Promise((resolve) => {
          this.server.close(() => {
            this.logger.info('HTTP server closed');
            resolve();
          });
        });
        
        // Close WebSocket connections
        if (this.services?.realtimeService) {
          this.services.realtimeService.closeAll();
          this.logger.info('WebSocket connections closed');
        }
        
        // Flush event bus
        if (this.eventBus.isConnected) {
          await this.eventBus.flush();
          this.logger.info('Event bus flushed');
        }
        
        // Disconnect from Kafka
        if (this.eventBus.isConnected) {
          await this.eventBus.disconnect();
          this.logger.info('Kafka disconnected');
        }
        
        // Close queue manager
        await this.queueManager.close();
        this.logger.info('Queue manager closed');
        
        // Final metrics
        this.logger.info('Final metrics', this.metrics.getMetrics());
        
        clearTimeout(forceExit);
        this.logger.info('Graceful shutdown complete', {
          totalUptime: Helpers.timeAgo(this.startTime)
        });
        
        process.exit(0);
        
      } catch (error) {
        this.logger.error('Error during shutdown', {
          error: error.message,
          stack: error.stack
        });
        clearTimeout(forceExit);
        process.exit(1);
      }
    };
    
    // Handle termination signals
    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT', () => shutdown('SIGINT'));
    
    // Handle uncaught exceptions
    process.on('uncaughtException', (error) => {
      this.logger.error('Uncaught exception', {
        error: error.message,
        stack: error.stack
      });
      shutdown('uncaughtException');
    });
    
    // Handle unhandled rejections
    process.on('unhandledRejection', (reason, promise) => {
      this.logger.error('Unhandled rejection', {
        reason: reason,
        promise: promise
      });
      shutdown('unhandledRejection');
    });
  }

  async start(port = config.port) {
    // Initialize if not already done
    if (!this.isInitialized) {
      await this.initialize();
    }
    
    return new Promise((resolve, reject) => {
      this.server.listen(port, (error) => {
        if (error) {
          this.logger.error('Failed to start server', error);
          reject(error);
          return;
        }
        
        this.logger.info('Server started successfully', {
          port,
          url: `http://localhost:${port}`,
          dashboardUrl: `http://localhost:${port}/dashboard`,
          metricsUrl: `http://localhost:${port}/metrics`,
          healthUrl: `http://localhost:${port}/health`,
          appId: this.appId
        });
        
        console.log('\n' + '='.repeat(50));
        console.log('🚀 Event-Driven E-Commerce Application');
        console.log('='.repeat(50));
        console.log(`📡 Server:        http://localhost:${port}`);
        console.log(`🖥️  Dashboard:     http://localhost:${port}/dashboard`);
        console.log(`📊 Metrics:       http://localhost:${port}/metrics`);
        console.log(`❤️  Health Check:  http://localhost:${port}/health`);
        console.log(`🔌 WebSocket:     ws://localhost:${port}`);
        console.log(`📦 API Base:      http://localhost:${port}/api`);
        console.log('='.repeat(50) + '\n');
        
        resolve(this.server);
      });
      
      // Handle server errors
      this.server.on('error', (error) => {
        this.logger.error('Server error', {
          error: error.message,
          stack: error.stack
        });
        reject(error);
      });
    });
  }

  async stop() {
    if (!this.isShuttingDown) {
      // Call shutdown with 'manual' signal
      await this.setupGracefulShutdown();
    }
  }

  getApp() {
    return this.app;
  }

  getServer() {
    return this.server;
  }

  getServices() {
    return this.services;
  }

  getMetrics() {
    return this.metrics;
  }

  getLogger() {
    return this.logger;
  }
}

// Start application
if (require.main === module) {
  const app = new Application();
  
  app.start()
    .then(() => {
      app.logger.info('Application is running');
    })
    .catch((error) => {
      console.error('Failed to start application:', error);
      process.exit(1);
    });
}

module.exports = Application;
