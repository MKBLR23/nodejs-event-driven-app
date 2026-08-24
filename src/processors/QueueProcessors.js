const express = require('express');
const Helpers = require('../utils/helpers');

class OrderService {
  constructor(eventBus, queueManager, validator) {
    this.eventBus = eventBus;
    this.queueManager = queueManager;
    this.validator = validator;
    this.router = express.Router();
    
    // Initialize logger
    this.logger = Helpers.createLogger('order-service');
    
    // In-memory store for demo
    this.orders = new Map();
    
    this.setupRoutes();
    this.setupEventHandlers();
  }

  setupRoutes() {
    // Create order
    this.router.post('/orders', async (req, res) => {
      const startTime = Date.now();
      const requestId = req.requestId;
      const correlationId = req.correlationId;
      
      this.logger.info('Creating new order', { requestId, correlationId });
      
      try {
        const orderData = req.body;
        const orderId = Helpers.generateId();

        // Create event
        const orderEvent = {
          id: Helpers.generateId(),
          type: 'order.created',
          data: {
            orderId,
            customerId: orderData.customerId,
            items: orderData.items,
            total: orderData.total,
            currency: orderData.currency || 'USD'
          },
          metadata: {
            timestamp: Date.now(),
            source: 'order-service',
            correlationId,
            requestId
          }
        };

        // Validate event
        this.validator.validateOrThrow(orderEvent);

        // Store order
        this.orders.set(orderId, {
          ...orderData,
          orderId,
          status: 'created',
          createdAt: Date.now(),
          correlationId,
          requestId
        });

        // Publish event to stream with retry
        await Helpers.retryWithBackoff(
          async () => {
            await this.eventBus.publish('orders', orderEvent);
          },
          {
            maxAttempts: 3,
            onRetry: (error, attempt, delay) => {
              this.logger.warn(`Retrying event publish (attempt ${attempt + 1}/3)`, {
                orderId,
                error: error.message,
                delay: `${delay}ms`
              });
            }
          }
        );

        // Add to processing queue
        await this.queueManager.addJob('order-processing', 'process-order', {
          orderId,
          orderData,
          correlationId,
          requestId
        });

        // Add to payment queue
        await this.queueManager.addJob('payment-processing', 'process-payment', {
          orderId,
          amount: orderData.total,
          customerId: orderData.customerId,
          correlationId,
          requestId
        });

        const processingTime = Date.now() - startTime;
        
        this.logger.info('Order created successfully', {
          orderId,
          processingTime: `${processingTime}ms`
        });

        res.status(202).json({
          status: 'accepted',
          orderId,
          correlationId,
          requestId,
          message: 'Order received and processing',
          processingTime: `${processingTime}ms`
        });
      } catch (error) {
        this.logger.error('Error creating order', {
          error: error.message,
          requestId,
          correlationId
        });
        
        res.status(400).json({
          status: 'error',
          message: error.message,
          validationErrors: error.validationErrors,
          correlationId,
          requestId
        });
      }
    });

    // Get order by ID
    this.router.get('/orders/:orderId', (req, res) => {
      const { orderId } = req.params;
      const order = this.orders.get(orderId);
      
      if (!order) {
        return res.status(404).json({ 
          error: 'Order not found',
          correlationId: req.correlationId
        });
      }
      
      // Don't expose internal fields
      const publicOrder = Helpers.cleanObject(order);
      
      res.json({
        data: publicOrder,
        correlationId: req.correlationId
      });
    });

    // Get all orders with pagination
    this.router.get('/orders', (req, res) => {
      const page = parseInt(req.query.page) || 1;
      const limit = parseInt(req.query.limit) || 10;
      const status = req.query.status;
      
      let orders = Array.from(this.orders.values());
      
      // Filter by status
      if (status) {
        orders = orders.filter(order => order.status === status);
      }
      
      // Paginate
      const total = orders.length;
      const totalPages = Math.ceil(total / limit);
      const startIndex = (page - 1) * limit;
      const endIndex = startIndex + limit;
      const paginatedOrders = orders.slice(startIndex, endIndex);
      
      res.json({
        data: paginatedOrders,
        pagination: {
          page,
          limit,
          total,
          totalPages,
          hasNext: page < totalPages,
          hasPrevious: page > 1
        },
        correlationId: req.correlationId
      });
    });

    // Get order statistics
    this.router.get('/orders/stats', (req, res) => {
      const orders = Array.from(this.orders.values());
      
      const stats = {
        total: orders.length,
        statusCounts: {},
        totalValue: 0,
        averageValue: 0
      };
      
      for (const order of orders) {
        stats.statusCounts[order.status] = (stats.statusCounts[order.status] || 0) + 1;
        stats.totalValue += order.total || 0;
      }
      
      if (stats.total > 0) {
        stats.averageValue = Helpers.roundTo(stats.totalValue / stats.total, 2);
      }
      
      res.json({
        data: stats,
        correlationId: req.correlationId
      });
    });
  }

  setupEventHandlers() {
    // Handle payment events
    this.eventBus.on('event-published', ({ topic, event }) => {
      if (topic === 'payments' && event.type === 'payment.completed') {
        const order = this.orders.get(event.data.orderId);
        if (order) {
          order.status = 'paid';
          order.paymentDetails = event.data;
          order.paidAt = Date.now();
          
          this.logger.info('Order marked as paid', {
            orderId: event.data.orderId,
            transactionId: event.data.transactionId
          });
        }
      }
      
      // Handle inventory events
      if (topic === 'inventory' && event.type === 'inventory.updated') {
        this.logger.debug('Inventory updated', {
          productId: event.data.productId,
          quantity: event.data.quantity
        });
      }
    });
  }

  getRouter() {
    return this.router;
  }

  getOrder(orderId) {
    return this.orders.get(orderId);
  }

  getAllOrders() {
    return Array.from(this.orders.values());
  }

  getOrderStats() {
    const orders = this.getAllOrders();
    
    return {
      total: orders.length,
      byStatus: orders.reduce((acc, order) => {
        acc[order.status] = (acc[order.status] || 0) + 1;
        return acc;
      }, {}),
      totalValue: orders.reduce((sum, order) => sum + (order.total || 0), 0)
    };
  }
}

module.exports = OrderService;