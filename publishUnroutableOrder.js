// publishUnroutableOrder.js

const { connectRabbitMQ } = require('./lib/rabbitmq');

/**
 * @description Publishes an order event with an unroutable key to demonstrate alternate exchange.
 */
const publishUnroutableOrder = async () => {
  try {
    await connectRabbitMQ();

    const orderDetails = {
      orderId: `ORD-ALT-${Date.now()}`,
      userId: 'user-999',
      item: 'Smartphone',
      quantity: 1,
      total: 800,
      userEmail: 'altcustomer@test.com'
    };

    // Use a routing key that is NOT bound to any queue in the main exchange
    const unroutableKey = 'order.unroutable';

    // Publish using the main exchange, but with an unroutable key
    const { channel } = await connectRabbitMQ();
    await channel.publish('orders_exchange', unroutableKey, Buffer.from(JSON.stringify(orderDetails)), { persistent: true });
    await channel.waitForConfirms();

    console.log('Unroutable order published. It should be routed to the alternate exchange.');
    setTimeout(() => process.exit(0), 500);
  } catch (error) {
    console.error('Error publishing unroutable order:', error);
    process.exit(1);
  }
};

publishUnroutableOrder();
