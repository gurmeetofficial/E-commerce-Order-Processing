// services/notificationService.js

require('dotenv').config();
const { connectRabbitMQ, EXCHANGE_NAME } = require('../lib/rabbitmq');

const QUEUE_NAME = process.env.NOTIFICATION_QUEUE_NAME || 'notification_queue';
const BINDING_KEYS = process.env.NOTIFICATION_BINDING_KEYS ? process.env.NOTIFICATION_BINDING_KEYS.split(',') : ['order.paid', 'order.failed'];

/**
 * @description Simulates sending an email notification.
 * @param {string} to - The recipient's email address.
 * @param {string} subject - The email subject.
 * @param {string} body - The email body.
 */
const sendEmail = (to, subject, body) => {
    console.log(`Sending email to ${to}`);
    console.log(`   Subject: ${subject}`);
    console.log(`   Body: ${body}`);
};


/**
 * @description Main function to start the notification service consumer.
 */
const startNotificationService = async () => {
    try {
        const { channel } = await connectRabbitMQ();

        // Prefetch count to 2
        channel.prefetch(2);

        await channel.assertQueue(QUEUE_NAME, { durable: true });

        // Create a binding for each key this service is interested in
        for (const key of BINDING_KEYS) {
            await channel.bindQueue(QUEUE_NAME, EXCHANGE_NAME, key);
        }

        console.log(`Notification Service waiting for messages. To exit press CTRL+C`);

        channel.consume(QUEUE_NAME, (msg) => {
            if (msg.content) {
                const orderDetails = JSON.parse(msg.content.toString());
                const routingKey = msg.fields.routingKey;

                console.log(`Received event [${routingKey}] for order ${orderDetails.orderId}`);
                
                if (routingKey === 'order.paid') {
                    sendEmail(
                        orderDetails.userEmail,
                        'Payment Successful!',
                        `Hi there, your payment for order ${orderDetails.orderId} was successful.`
                    );
                } else if (routingKey === 'order.failed') {
                    sendEmail(
                        orderDetails.userEmail,
                        'Payment Failed',
                        `Hi there, unfortunately your payment for order ${orderDetails.orderId} failed.`
                    );
                }

                channel.ack(msg);
            }
        }, { noAck: false });

    } catch (error) {
        console.error('Error in Notification Service:', error);
    }
};

startNotificationService();