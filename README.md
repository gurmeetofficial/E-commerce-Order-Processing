# E-commerce Order Processing with RabbitMQ

This project demonstrates advanced RabbitMQ patterns in a simulated e-commerce order processing system. It includes features such as alternate exchanges, dead letter queues, publisher confirms, prefetch control, and more.

## Features
- **Order Placement:** Place orders and publish events to RabbitMQ.
- **Payment Service:** Processes payments, uses DLQ for failed payments, and sets prefetch for fair dispatch.
- **Inventory Service:** Updates inventory on successful payment, with prefetch control.
- **Notification Service:** Sends notifications for payment events, supports multiple binding keys and prefetch.
- **Alternate Exchange:** Handles unroutable messages and routes them to a backup queue.
- **Publisher Confirms:** Ensures reliable message publishing.
- **Dead Letter Queue (DLQ):** Automatically moves failed messages for later analysis.

## Scripts
- `placeOrder.js`: Simulates placing a new order.
- `publishUnroutableOrder.js`: Publishes an order with an unroutable key to test alternate exchange.

## How to Run
1. **Start RabbitMQ** (local or Docker)
2. **Install dependencies:**
   ```bash
   npm install
   ```
3. **Run services:**
   ```bash
   node services/paymentService.js
   node services/inventoryService.js
   node services/notificationService.js
   ```
4. **Place an order:**
   ```bash
   node placeOrder.js
   ```
5. **Test alternate exchange:**
   ```bash
   node publishUnroutableOrder.js
   ```

## Advanced Experiments
- Message TTL
- Priority Queues
- Delayed Messaging
- RPC Pattern
- Monitoring with RabbitMQ Management Plugin

## Folder Structure
```
lib/rabbitmq.js         # RabbitMQ connection and helpers
services/paymentService.js
services/inventoryService.js
services/notificationService.js
placeOrder.js
publishUnroutableOrder.js
```

## Contributing
Feel free to fork and submit PRs for new RabbitMQ patterns or improvements!

## License
MIT
# E-commerce-Order-Processing
