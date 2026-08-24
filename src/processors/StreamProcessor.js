class StreamProcessor {
  constructor(eventBus) {
    this.eventBus = eventBus;
    this.state = new Map();
    this.windowState = new Map();
    
    this.setupStreams();
  }

  setupStreams() {
    // Process order events for analytics
    this.eventBus.subscribe('orders', 'order-analytics', async (event) => {
      await this.processOrderEvent(event);
    });

    // Process payment events
    this.eventBus.subscribe('payments', 'payment-analytics', async (event) => {
      await this.processPaymentEvent(event);
    });

    // Process inventory events
    this.eventBus.subscribe('inventory', 'inventory-analytics', async (event) => {
      await this.processInventoryEvent(event);
    });
  }

  async processOrderEvent(event) {
    const orderId = event.data.orderId;
    
    // Track order state
    this.state.set(`order:${orderId}`, {
      ...event.data,
      status: 'created',
      createdAt: event.metadata.timestamp
    });

    // Window aggregation (5-minute windows)
    const windowStart = Math.floor(event.metadata.timestamp / 300000) * 300000;
    const windowKey = `orders:${windowStart}`;
    
    const windowData = this.windowState.get(windowKey) || {
      count: 0,
      totalValue: 0,
      startTime: windowStart
    };
    
    windowData.count++;
    windowData.totalValue += event.data.total;
    this.windowState.set(windowKey, windowData);

    // Publish analytics
    await this.eventBus.publish('analytics', {
      type: 'order.analytics',
      data: {
        windowStart,
        orderCount: windowData.count,
        totalValue: windowData.totalValue,
        averageOrderValue: windowData.totalValue / windowData.count
      },
      metadata: {
        timestamp: Date.now(),
        source: 'stream-processor'
      }
    });
  }

  async processPaymentEvent(event) {
    // Join with order state
    const orderId = event.data.orderId;
    const orderState = this.state.get(`order:${orderId}`);
    
    if (orderState) {
      orderState.status = 'paid';
      orderState.paymentInfo = event.data;
      
      // Emit joined event
      await this.eventBus.publish('analytics', {
        type: 'order.completed',
        data: {
          orderId,
          orderValue: orderState.total,
          paymentAmount: event.data.amount,
          completedAt: event.metadata.timestamp
        }
      });
    }
  }

  async processInventoryEvent(event) {
    // Track low inventory
    if (event.data.quantity < 10) {
      await this.eventBus.publish('notifications', {
        type: 'inventory.low',
        data: {
          productId: event.data.productId,
          quantity: event.data.quantity,
          threshold: 10
        },
        metadata: {
          timestamp: Date.now(),
          source: 'stream-processor'
        }
      });
    }
  }

  getAnalytics() {
    return {
      orderState: Object.fromEntries(this.state),
      windows: Object.fromEntries(this.windowState)
    };
  }
}

module.exports = StreamProcessor;