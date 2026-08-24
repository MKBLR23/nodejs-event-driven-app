class InventoryService {
  constructor(eventBus, queueManager) {
    this.eventBus = eventBus;
    this.queueManager = queueManager;
    
    // Initial inventory
    this.inventory = new Map([
      ['product-1', 100],
      ['product-2', 50],
      ['product-3', 75]
    ]);
    
    this.setupWorker();
    this.setupEventHandlers();
  }

  setupWorker() {
    this.queueManager.registerWorker('inventory-update', async (job) => {
      const { productId, quantity, operation } = job.data;
      
      console.log(`📦 Updating inventory for ${productId}`);
      
      const currentQuantity = this.inventory.get(productId) || 0;
      let newQuantity;
      
      switch (operation) {
        case 'add':
          newQuantity = currentQuantity + quantity;
          break;
        case 'subtract':
          newQuantity = currentQuantity - quantity;
          if (newQuantity < 0) {
            throw new Error(`Insufficient inventory for ${productId}`);
          }
          break;
        case 'set':
          newQuantity = quantity;
          break;
      }
      
      this.inventory.set(productId, newQuantity);
      
      // Publish inventory update event
      await this.eventBus.publish('inventory', {
        type: 'inventory.updated',
        data: {
          productId,
          quantity: newQuantity,
          operation,
          reason: 'order-processing'
        },
        metadata: {
          timestamp: Date.now(),
          source: 'inventory-service'
        }
      });
      
      return { productId, quantity: newQuantity };
    });
  }

  setupEventHandlers() {
    // Listen for order events to update inventory
    this.eventBus.on('event-published', async ({ topic, event }) => {
      if (topic === 'orders' && event.type === 'order.created') {
        // Add inventory updates to queue
        for (const item of event.data.items) {
          await this.queueManager.addJob('inventory-update', 'update-inventory', {
            productId: item.productId,
            quantity: item.quantity,
            operation: 'subtract'
          });
        }
      }
    });
  }

  getInventory() {
    return Object.fromEntries(this.inventory);
  }
}

module.exports = InventoryService;