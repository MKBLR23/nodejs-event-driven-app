const request = require('supertest');
const Application = require('../src/server');

describe('Event-Driven E-Commerce Application', () => {
  let app;
  let server;
  
  beforeAll(async () => {
    app = new Application();
    await app.initialize();
    server = await app.start(3001);
  });
  
  afterAll(async () => {
    await new Promise((resolve) => server.close(resolve));
    await app.eventBus.disconnect();
    await app.queueManager.close();
  });
  
  test('Health check endpoint', async () => {
    const response = await request(server).get('/health');
    expect(response.status).toBe(200);
    expect(response.body.status).toBe('healthy');
  });
  
  test('Create order successfully', async () => {
    const orderData = {
      customerId: 'customer-123',
      items: [
        { productId: 'product-1', quantity: 2, price: 50 },
        { productId: 'product-2', quantity: 1, price: 30 }
      ],
      total: 130,
      currency: 'USD'
    };
    
    const response = await request(server)
      .post('/api/orders')
      .send(orderData)
      .set('X-Correlation-Id', 'test-correlation-123');
    
    expect(response.status).toBe(202);
    expect(response.body.status).toBe('accepted');
    expect(response.body.orderId).toBeDefined();
    expect(response.body.correlationId).toBe('test-correlation-123');
  });
  
  test('Create order with invalid data', async () => {
    const invalidOrder = {
      customerId: 'customer-123',
      items: [],  // Empty items array should fail
      total: 0
    };
    
    const response = await request(server)
      .post('/api/orders')
      .send(invalidOrder);
    
    expect(response.status).toBe(400);
    expect(response.body.status).toBe('error');
  });
  
  test('Get orders list', async () => {
    const response = await request(server).get('/api/orders');
    expect(response.status).toBe(200);
    expect(Array.isArray(response.body)).toBe(true);
  });
  
  test('Get inventory', async () => {
    const response = await request(server).get('/api/inventory');
    expect(response.status).toBe(200);
    expect(response.body).toHaveProperty('product-1');
  });
  
  test('Get metrics', async () => {
    const response = await request(server).get('/metrics');
    expect(response.status).toBe(200);
    expect(response.body).toHaveProperty('uptime');
    expect(response.body).toHaveProperty('eventCounts');
    expect(response.body).toHaveProperty('queues');
  });
});