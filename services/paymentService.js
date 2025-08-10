// services/paymentService.js

require('dotenv').config();
const { connectRabbitMQ, publishMessage, EXCHANGE_NAME } = require('../lib/rabbitmq');

const QUEUE_NAME = process.env.PAYMENT_QUEUE_NAME || 'payment_processing_queue';
const BINDING_KEY = process.env.PAYMENT_BINDING_KEY || 'order.created';
const DLQ_NAME = process.env.PAYMENT_DLQ_NAME || 'payment_failed_dlq';
const DLQ_BINDING_KEY = process.env.PAYMENT_DLQ_BINDING_KEY || 'order.failed_payment';

/**
 * @description Simulates processing a payment.
 * @param {object} orderDetails - The details of the order to process.
 * @returns {Promise<boolean>} A promise that resolves to true for success, false for failure.
 */
const processPayment = (orderDetails) => {
  console.log(`Processing payment for order ${orderDetails.orderId}...`);
  // Simulate a 50/50 chance of payment success or failure
  return new Promise(resolve => {
    setTimeout(() => {
      const isSuccess = Math.random() > 0.5;
      resolve(isSuccess);
    }, 2000); // Simulate 2-second processing time
  });
};

/**
 * @description Main function to start the payment service consumer.
 */
const startPaymentService = async () => {
  try {
    const { channel } = await connectRabbitMQ();

    // Prefetch count to 2
    channel.prefetch(2);

    // Assert a queue for this service with DLQ settings. `durable: true` ensures it survives broker restarts.
    await channel.assertQueue(QUEUE_NAME, {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': EXCHANGE_NAME,
        'x-dead-letter-routing-key': DLQ_BINDING_KEY
      }
    });

    // Assert the DLQ itself
    await channel.assertQueue(DLQ_NAME, { durable: true });
    await channel.bindQueue(DLQ_NAME, EXCHANGE_NAME, DLQ_BINDING_KEY);

    console.log(`Payment Service waiting for messages with key [${BINDING_KEY}]. To exit press CTRL+C`);

    // Consume messages from the queue
    channel.consume(QUEUE_NAME, async (msg) => {
      if (msg.content) {
        const orderDetails = JSON.parse(msg.content.toString());
        console.log(`Received order to process: ${orderDetails.orderId}`);

        const paymentSuccess = await processPayment(orderDetails);

        if (paymentSuccess) {
          console.log(`Payment successful for order ${orderDetails.orderId}`);
          await publishMessage(QUEUE_NAME, 'order.paid', orderDetails);
          channel.ack(msg);
        } else {
          console.log(`Payment failed for order ${orderDetails.orderId}`);
          // Reject the message so it moves to DLQ
          channel.nack(msg, false, false);
        }
      }
    }, {
      // `noAck: false` ensures message acknowledgment is required
      noAck: false
    });

  } catch (error) {
    console.error('Error in Payment Service:', error);
  }
};

startPaymentService();