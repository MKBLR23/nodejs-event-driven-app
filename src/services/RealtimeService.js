const WebSocket = require('ws');
const { v4: uuidv4 } = require('uuid');

class RealtimeService {
  constructor(server) {
    this.wss = new WebSocket.Server({ server });
    this.clients = new Map();
    
    this.setupWebSocket();
  }

  setupWebSocket() {
    this.wss.on('connection', (ws, req) => {
      const clientId = uuidv4();
      const userId = this.extractUserId(req);
      
      this.clients.set(clientId, {
        ws,
        userId,
        subscriptions: new Set(['all']),
        connectedAt: Date.now(),
        lastPing: Date.now()
      });

      console.log(`🔌 Client connected: ${clientId} (user: ${userId || 'anonymous'})`);

      // Send welcome message
      ws.send(JSON.stringify({
        type: 'connected',
        clientId,
        timestamp: Date.now()
      }));

      // Handle messages
      ws.on('message', (data) => {
        try {
          const message = JSON.parse(data);
          this.handleClientMessage(clientId, message);
        } catch (error) {
          console.error('Invalid WebSocket message:', error);
        }
      });

      // Handle ping/pong
      ws.on('pong', () => {
        const client = this.clients.get(clientId);
        if (client) {
          client.lastPing = Date.now();
        }
      });

      // Handle disconnect
      ws.on('close', () => {
        this.clients.delete(clientId);
        console.log(`🔌 Client disconnected: ${clientId}`);
      });

      // Handle errors
      ws.on('error', (error) => {
        console.error(`WebSocket error for ${clientId}:`, error);
        this.clients.delete(clientId);
      });
    });

    // Heartbeat
    setInterval(() => {
      const now = Date.now();
      
      for (const [clientId, client] of this.clients) {
        if (now - client.lastPing > 30000) {
          console.log(`💔 Client ${clientId} timed out`);
          client.ws.terminate();
          this.clients.delete(clientId);
        } else if (client.ws.readyState === WebSocket.OPEN) {
          client.ws.ping();
        }
      }
    }, 10000);
  }

  handleClientMessage(clientId, message) {
    const client = this.clients.get(clientId);
    if (!client) return;

    switch (message.type) {
      case 'subscribe':
        client.subscriptions.add(message.channel);
        client.ws.send(JSON.stringify({
          type: 'subscribed',
          channel: message.channel
        }));
        break;
        
      case 'unsubscribe':
        client.subscriptions.delete(message.channel);
        client.ws.send(JSON.stringify({
          type: 'unsubscribed',
          channel: message.channel
        }));
        break;
    }
  }

  pushToUser(userId, data) {
    const message = JSON.stringify(data);
    let sent = false;
    
    for (const [clientId, client] of this.clients) {
      if (client.userId === userId && client.ws.readyState === WebSocket.OPEN) {
        client.ws.send(message);
        sent = true;
      }
    }
    
    return sent;
  }

  pushToChannel(channel, data) {
    const message = JSON.stringify(data);
    let sentCount = 0;
    
    for (const [clientId, client] of this.clients) {
      if (client.subscriptions.has(channel) && client.ws.readyState === WebSocket.OPEN) {
        client.ws.send(message);
        sentCount++;
      }
    }
    
    return sentCount;
  }

  broadcast(data) {
    const message = JSON.stringify(data);
    
    for (const [clientId, client] of this.clients) {
      if (client.ws.readyState === WebSocket.OPEN) {
        client.ws.send(message);
      }
    }
  }

  extractUserId(req) {
    // Extract from query params or headers
    const url = new URL(req.url, 'http://localhost');
    return url.searchParams.get('userId');
  }

  getConnectedClients() {
    return Array.from(this.clients.values()).map(client => ({
      userId: client.userId,
      subscriptions: Array.from(client.subscriptions),
      connectedAt: client.connectedAt
    }));
  }

  closeAll() {
    for (const [clientId, client] of this.clients) {
      client.ws.close(1000, 'Server shutting down');
    }
    this.wss.close();
  }
}

module.exports = RealtimeService;