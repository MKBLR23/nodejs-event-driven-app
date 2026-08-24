const { Kafka, logLevel } = require('kafkajs');
const EventEmitter = require('events');
const { v4: uuidv4 } = require('uuid');

class EventBus extends EventEmitter {
  constructor(config) {
    super();
    this.config = config;
    this.kafka = null;
    this.producer = null;
    this.consumers = new Map();
    this.isConnected = false;
  }

  async connect() {
    try {
      this.kafka = new Kafka({
        clientId: this.config.clientId,
        brokers: this.config.brokers,
        logLevel: logLevel.ERROR,
        retry: {
          initialRetryTime: 300,
          retries: 5
        }
      });

      this.producer = this.kafka.producer({
        allowAutoTopicCreation: true,
        transactionTimeout: 30000
      });

      await this.producer.connect();
      this.isConnected = true;
      console.log('✅ Kafka connected');
      
      // Emit connection event
      this.emit('connected');
      
      return this;
    } catch (error) {
      console.error('Failed to connect to Kafka:', error);
      throw error;
    }
  }

  async publish(topic, event, options = {}) {
    if (!this.isConnected) {
      throw new Error('EventBus not connected');
    }

    const enrichedEvent = {
      ...event,
      id: event.id || uuidv4(),
      metadata: {
        timestamp: Date.now(),
        source: this.config.clientId,
        correlationId: event.metadata?.correlationId || uuidv4(),
        ...event.metadata
      }
    };

    const message = {
      key: enrichedEvent.id,
      value: JSON.stringify(enrichedEvent),
      headers: {
        'event-type': enrichedEvent.type,
        'event-id': enrichedEvent.id,
        'timestamp': String(enrichedEvent.metadata.timestamp)
      }
    };

    try {
      const result = await this.producer.send({
        topic,
        messages: [message],
        acks: options.acks || -1
      });

      // Emit event for local listeners
      this.emit('event-published', { topic, event: enrichedEvent });
      
      return result;
    } catch (error) {
      console.error(`Failed to publish to ${topic}:`, error);
      throw error;
    }
  }

  async subscribe(topic, groupId, handler, options = {}) {
    if (!this.isConnected) {
      throw new Error('EventBus not connected');
    }

    const consumer = this.kafka.consumer({
      groupId,
      sessionTimeout: options.sessionTimeout || 30000,
      heartbeatInterval: options.heartbeatInterval || 3000,
      rebalanceTimeout: options.rebalanceTimeout || 60000,
      maxBytesPerPartition: options.maxBytes || 1048576
    });

    try {
      await consumer.connect();
      await consumer.subscribe({ 
        topic, 
        fromBeginning: options.fromBeginning || false 
      });

      await consumer.run({
        autoCommit: options.autoCommit !== false,
        autoCommitInterval: options.autoCommitInterval || 5000,
        eachMessage: async ({ topic, partition, message }) => {
          const startTime = Date.now();
          
          try {
            const event = JSON.parse(message.value.toString());
            event._metadata = {
              partition,
              offset: message.offset,
              topic
            };

            // Process event
            await handler(event);
            
            // Record success metric
            this.emit('message-processed', {
              topic,
              duration: Date.now() - startTime,
              success: true
            });

          } catch (error) {
            console.error(`Error processing message from ${topic}:`, error);
            
            // Record failure metric
            this.emit('message-processed', {
              topic,
              duration: Date.now() - startTime,
              success: false,
              error: error.message
            });

            // Publish to dead letter topic
            if (options.deadLetterTopic) {
              await this.publish(options.deadLetterTopic, {
                type: 'processing.error',
                data: {
                  originalTopic: topic,
                  originalEvent: JSON.parse(message.value.toString()),
                  error: error.message,
                  errorStack: error.stack,
                  failedAt: Date.now()
                }
              });
            }

            // Re-throw if manual commit
            if (options.manualCommit) {
              throw error;
            }
          }
        }
      });

      const consumerKey = `${topic}-${groupId}`;
      this.consumers.set(consumerKey, consumer);
      
      console.log(`✅ Subscribed to ${topic} (group: ${groupId})`);
      
      return consumer;
    } catch (error) {
      console.error(`Failed to subscribe to ${topic}:`, error);
      throw error;
    }
  }

  async flush() {
    if (this.producer) {
      await this.producer.flush();
    }
  }

  async disconnect() {
    console.log('Disconnecting from Kafka...');
    
    // Disconnect all consumers
    for (const [key, consumer] of this.consumers) {
      try {
        await consumer.disconnect();
        console.log(`✅ Disconnected consumer: ${key}`);
      } catch (error) {
        console.error(`Failed to disconnect consumer ${key}:`, error);
      }
    }
    
    this.consumers.clear();

    // Disconnect producer
    if (this.producer) {
      await this.producer.disconnect();
      console.log('✅ Producer disconnected');
    }

    this.isConnected = false;
    this.emit('disconnected');
  }
}

module.exports = EventBus;