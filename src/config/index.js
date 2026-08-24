require('dotenv').config();

module.exports = {
  port: process.env.PORT || 3000,
  
  kafka: {
    clientId: 'ecommerce-app',
    brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
    topics: {
      orders: 'orders',
      payments: 'payments',
      inventory: 'inventory',
      notifications: 'notifications',
      analytics: 'analytics',
      deadLetter: 'dead-letter'
    }
  },
  
  redis: {
    host: process.env.REDIS_HOST || 'localhost',
    port: process.env.REDIS_PORT || 6379
  },
  
  queues: {
    paymentProcessing: 'payment-processing',
    inventoryUpdate: 'inventory-update',
    notifications: 'notifications',
    deadLetter: 'dead-letter-queue'
  }
};