require('dotenv').config();
const amqplib = require('amqplib');

// Configuration
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const EXCHANGE_NAME = process.env.EXCHANGE_NAME;
const EXCHANGE_TYPE = process.env.EXCHANGE_TYPE;

// Singleton state for connection and channel
let connection = null;
let channel = null;

/**
 * @description Connects to RabbitMQ, creates a channel, and asserts the exchange.
 * This function implements a singleton pattern to ensure only one connection is made.
 * @returns {Promise<{connection: amqplib.Connection, channel: amqplib.Channel}>} An object containing the connection and channel.
 */
const connectRabbitMQ = async () => {
  // If a connection already exists, return the existing channel
  if (channel) {
    return { connection, channel };
  }

  try {
    console.log('🔌 Connecting to RabbitMQ...');
    connection = await amqplib.connect(RABBITMQ_URL);
    // Create a confirm channel for publisher confirms
    channel = await connection.createConfirmChannel();

    // Set prefetch count to 2
    channel.prefetch(2);

    // Assert the alternate exchange
    const ALT_EXCHANGE_NAME = 'orders_alt_exchange';
    await channel.assertExchange(ALT_EXCHANGE_NAME, 'fanout', { durable: true });
    await channel.assertExchange(EXCHANGE_NAME, EXCHANGE_TYPE, { durable: true, alternateExchange: ALT_EXCHANGE_NAME });

    // Assert a queue for alternate exchange
    const ALT_QUEUE_NAME = 'orders_alt_queue';
    await channel.assertQueue(ALT_QUEUE_NAME, { durable: true });
    await channel.bindQueue(ALT_QUEUE_NAME, ALT_EXCHANGE_NAME, '');

    console.log('RabbitMQ connected and exchange asserted.');
    
    // Handle connection closure
    connection.on('close', () => {
        console.error('RabbitMQ connection closed!');
        connection = null;
        channel = null;
        // Reconnection logic
        setTimeout(connectRabbitMQ, 5000); // Retry after 5 seconds

    });

    return { connection, channel };
  } catch (error) {
    throw new Error(`Failed to connect to RabbitMQ: ${error.message}`);
  }
};

/**
 * @description Publishes a message to the specified exchange with a routing key.
 * Ensures the queue exists and is bound to the exchange before publishing.
 * @param {string} queueName - The name of the queue to ensure exists.
 * @param {string} routingKey - The routing key for the message.
 * @param {object} message - The message payload (will be stringified).
 */
const publishMessage = async (queueName, routingKey, message) => {
    if(!channel) {
        throw new Error('Channel is not initialized. Please connect to RabbitMQ first.');
    }
    // Bind the queue to the exchange with the routing key
    await channel.bindQueue(queueName, EXCHANGE_NAME, routingKey);
    const payload = JSON.stringify(message);
    // The `persistent: true` option makes the message durable
    await channel.publish(EXCHANGE_NAME, routingKey, Buffer.from(payload), {persistent: true});
    await channel.waitForConfirms();
    console.log(`Message published to ${EXCHANGE_NAME} with routing key ${routingKey} and ensured queue ${queueName}`);
};

/**
 * @description Closes the RabbitMQ connection and channel.
 */
const closeConnection = async () => {
  if (channel) {
    await channel.close();
    console.log('Channel closed.');
  }
  if (connection) {
    await connection.close();
    console.log('Connection closed.');
  }
  connection = null;
  channel = null;
}

module.exports = {
  connectRabbitMQ,
  publishMessage,
  closeConnection,
  EXCHANGE_NAME,
};
// Exporting the exchange name for external use
// This allows other modules to use the same exchange without hardcoding the name
// It can be useful for subscribing to the same exchange or for consistency in message routing