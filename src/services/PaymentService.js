class PaymentService {
  constructor(eventBus, queueManager) {
    this.eventBus = eventBus;
    this.queueManager = queueManager;
    this.payments = new Map();
    
    this.setupWorker();
  }

  setupWorker() {
    this.queueManager.registerWorker('payment-processing', async (job) => {
      const { orderId, amount, customerId, correlationId } = job.data;
      
      console.log(`💳 Processing payment for order ${orderId}`);
      
      // Simulate payment processing
      const paymentResult = await this.processPayment({
        orderId,
        amount,
        customerId
      });
      
      // Store payment
      this.payments.set(orderId, paymentResult);
      
      // Publish payment event
      await this.eventBus.publish('payments', {
        type: 'payment.completed',
        data: {
          orderId,
          transactionId: paymentResult.transactionId,
          amount,
          method: 'credit_card',
          status: 'success'
        },
        metadata: {
          timestamp: Date.now(),
          source: 'payment-service',
          correlationId
        }
      });
      
      // Trigger notification
      await this.queueManager.addJob('notifications', 'send-payment-confirmation', {
        orderId,
        customerId,
        amount,
        transactionId: paymentResult.transactionId
      });
      
      return paymentResult;
    }, {
      concurrency: 5
    });
  }

  async processPayment({ orderId, amount, customerId }) {
    // Simulate payment gateway
    return new Promise((resolve) => {
      setTimeout(() => {
        resolve({
          success: true,
          transactionId: require('uuid').v4(),
          orderId,
          amount,
          processedAt: Date.now()
        });
      }, 1000);
    });
  }
}

module.exports = PaymentService;