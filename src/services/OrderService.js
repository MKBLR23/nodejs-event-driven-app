const express = require('express');
const { v4: uuidv4 } = require('uuid');

class OrderService {
  constructor(eventBus, queueManager, validator) {
    this.eventBus = eventBus;
    this.queueManager = queueManager;
    this.validator = validator;
    this.router = express.Router();
    
    // In-memory store for demo
    this.orders = new Map();
    
    this.setupRoutes();
    this.setupEventHandlers();
  }

  setupRoutes() {
    // Create order
    this.router.post('/orders', async (req, res) => {
      try {
        const orderData = req.body;
        const orderId = uuidv4();
        const correlationId = req.headers['x-correlation-id'] || uuidv4();

        // Create event
        const orderEvent = {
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
            correlationId
          }
        };

        // Validate event
        this.validator.validateOrThrow(orderEvent);

        // Store order
        this.orders.set(orderId, {
          ...orderData,
          orderId,
          status: 'created',
          createdAt: Date.now()
        });

        // Publish event to stream
        await this.eventBus.publish('orders', orderEvent);

        // Add to processing queue
        await this.queueManager.addJob('order-processing', 'process-order', {
          orderId,
          orderData,
          correlationId
        });

        // Add to payment queue
        await this.queueManager.addJob('payment-processing', 'process-payment', {
          orderId,
          amount: orderData.total,
          customerId: orderData.customerId,
          correlationId
        });

        res.status(202).json({
          status: 'accepted',
          orderId,
          correlationId,
          message: 'Order received and processing'
        });
      } catch (error) {
        console.error('Error creating order:', error);
        res.status(400).json({
          status: 'error',
          message: error.message,
          validationErrors: error.validationErrors
        });
      }
    });

    // Get order
    this.router.get('/orders/:orderId', (req, res) => {
      const order = this.orders.get(req.params.orderId);
      
      if (!order) {
        return res.status(404).json({ error: 'Order not found' });
      }
      
      res.json(order);
    });

    // Get all orders
    this.router.get('/orders', (req, res) => {
      res.json(Array.from(this.orders.values()));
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
        }
      }
    });
  }

  getRouter() {
    return this.router;
  }
}

module.exports = OrderService;