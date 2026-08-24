const Ajv = require('ajv');
const addFormats = require('ajv-formats');

class EventValidator {
  constructor() {
    this.ajv = new Ajv({ 
      allErrors: true,
      useDefaults: true,
      coerceTypes: true,
      strict: false
    });
    
    addFormats(this.ajv);
    
    this.schemas = new Map();
    this.validators = new Map();
    
    this.initializeSchemas();
  }

  initializeSchemas() {
    const schemas = {
      'order.created': {
        type: 'object',
        required: ['type', 'data'],
        properties: {
          type: { type: 'string', const: 'order.created' },
          data: {
            type: 'object',
            required: ['orderId', 'customerId', 'items', 'total'],
            properties: {
              orderId: { type: 'string', format: 'uuid' },
              customerId: { type: 'string', minLength: 1 },
              items: {
                type: 'array',
                minItems: 1,
                items: {
                  type: 'object',
                  required: ['productId', 'quantity', 'price'],
                  properties: {
                    productId: { type: 'string', minLength: 1 },
                    quantity: { type: 'integer', minimum: 1 },
                    price: { type: 'number', minimum: 0 }
                  }
                }
              },
              total: { type: 'number', minimum: 0 },
              currency: { 
                type: 'string', 
                enum: ['USD', 'EUR', 'GBP'],
                default: 'USD'
              }
            }
          }
        }
      },
      
      'payment.completed': {
        type: 'object',
        required: ['type', 'data'],
        properties: {
          type: { type: 'string', const: 'payment.completed' },
          data: {
            type: 'object',
            required: ['orderId', 'transactionId', 'amount'],
            properties: {
              orderId: { type: 'string', format: 'uuid' },
              transactionId: { type: 'string', minLength: 1 },
              amount: { type: 'number', minimum: 0 },
              method: { type: 'string' },
              status: { 
                type: 'string', 
                enum: ['success', 'failed', 'pending']
              }
            }
          }
        }
      },
      
      'inventory.updated': {
        type: 'object',
        required: ['type', 'data'],
        properties: {
          type: { type: 'string', const: 'inventory.updated' },
          data: {
            type: 'object',
            required: ['productId', 'quantity', 'operation'],
            properties: {
              productId: { type: 'string', minLength: 1 },
              quantity: { type: 'integer' },
              operation: { 
                type: 'string', 
                enum: ['add', 'subtract', 'set'] 
              },
              reason: { type: 'string' }
            }
          }
        }
      }
    };

    for (const [type, schema] of Object.entries(schemas)) {
      this.registerSchema(type, schema);
    }
  }

  registerSchema(eventType, schema) {
    this.schemas.set(eventType, schema);
    this.validators.set(eventType, this.ajv.compile(schema));
  }

  validate(event) {
    if (!event || !event.type) {
      throw new Error('Invalid event: missing type');
    }

    const validator = this.validators.get(event.type);
    
    if (!validator) {
      console.warn(`No schema defined for event type: ${event.type}`);
      return true; // Allow unknown events
    }

    const valid = validator(event);
    
    if (!valid) {
      const errors = validator.errors.map(err => ({
        path: err.instancePath,
        message: err.message,
        params: err.params,
        keyword: err.keyword
      }));
      
      const error = new Error(`Event validation failed: ${JSON.stringify(errors)}`);
      error.validationErrors = errors;
      throw error;
    }

    return true;
  }

  validateOrThrow(event) {
    return this.validate(event);
  }
}

module.exports = EventValidator;