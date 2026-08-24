class NotificationService {
  constructor(eventBus, queueManager, realtimeService) {
    this.eventBus = eventBus;
    this.queueManager = queueManager;
    this.realtimeService = realtimeService;
    
    this.setupWorker();
  }

  setupWorker() {
    this.queueManager.registerWorker('notifications', async (job) => {
      const { type, ...data } = job.data;
      
      console.log(`📧 Sending notification: ${type}`);
      
      switch (type) {
        case 'send-payment-confirmation':
          await this.sendPaymentConfirmation(data);
          break;
        case 'send-order-status':
          await this.sendOrderStatus(data);
          break;
        default:
          console.log(`Unknown notification type: ${type}`);
      }
      
      return { sent: true, type };
    });
  }

  async sendPaymentConfirmation({ orderId, customerId, amount, transactionId }) {
    // Simulate email sending
    console.log(`Email sent to ${customerId}: Payment of $${amount} received for order ${orderId}`);
    
    // Send real-time notification via WebSocket
    this.realtimeService.pushToUser(customerId, {
      type: 'payment-confirmation',
      orderId,
      amount,
      transactionId,
      timestamp: Date.now()
    });
  }

  async sendOrderStatus({ orderId, customerId, status }) {
    console.log(`Order ${orderId} status update sent to ${customerId}: ${status}`);
    
    this.realtimeService.pushToUser(customerId, {
      type: 'order-status-update',
      orderId,
      status,
      timestamp: Date.now()
    });
  }
}

module.exports = NotificationService;