// services/inventoryService.js

require('dotenv').config();
const { connectRabbitMQ, EXCHANGE_NAME } = require('../lib/rabbitmq');

const QUEUE_NAME = process.env.INVENTORY_QUEUE_NAME || 'inventory_queue';
const BINDING_KEY = process.env.INVENTORY_BINDING_KEY || 'order.paid';

/**
 * @description Simulates updating inventory in a database.
 * @param {object} orderDetails - The details of the paid order.
 */
const updateInventory = (orderDetails) => {
  console.log(`Updating inventory for item: ${orderDetails.item}. Quantity: -${orderDetails.quantity}`);
  // In a real app, this would be a database call.
};

/**
 * @description Main function to start the inventory service consumer.
 */
const startInventoryService = async () => {
  try {
    const { channel } = await connectRabbitMQ();

    // Prefetch count to 2
    channel.prefetch(2);

    await channel.assertQueue(QUEUE_NAME, { durable: true });
    await channel.bindQueue(QUEUE_NAME, EXCHANGE_NAME, BINDING_KEY);

    console.log(`Inventory Service waiting for messages with key [${BINDING_KEY}]. To exit press CTRL+C`);

    channel.consume(QUEUE_NAME, (msg) => {
      if (msg.content) {
        const orderDetails = JSON.parse(msg.content.toString());
        console.log(`Received paid order to update inventory: ${orderDetails.orderId}`);

        updateInventory(orderDetails);
        
        channel.ack(msg);
      }
    }, { noAck: false });

  } catch (error) {
    console.error('Error in Inventory Service:', error);
  }
};

startInventoryService();