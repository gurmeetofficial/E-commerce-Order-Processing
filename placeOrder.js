// placeOrder.js

const { connectRabbitMQ, publishMessage } = require('./lib/rabbitmq');

/**
 * @description Main function to place a simulated order.
 * Connects to RabbitMQ and publishes an 'order.created' event.
 */
const placeOrder = async () => {
  try {
    // Ensure RabbitMQ is connected before publishing
    await connectRabbitMQ();

    const orderDetails = {
      orderId: `ORD-${Date.now()}`,
      userId: 'user-123',
      item: 'Laptop',
      quantity: 1,
      total: 1500,
      userEmail: 'customer@test.com'
    };

    // Publish the message with the 'order.created' routing key
    await publishMessage('payment_processing_queue', 'order.created', orderDetails);

    console.log('Order placed successfully!');
    
    // In a real app, you might not close the connection immediately.
    // For this script, we'll close it after a short delay to ensure message is sent.
    setTimeout(() => {
        process.exit(0);
    }, 500);

  } catch (error) {
    console.error('Error placing order:', error);
    process.exit(1);
  }
};

placeOrder();