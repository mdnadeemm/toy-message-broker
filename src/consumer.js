/**
 * Consumer — a helper that receives and processes messages.
 *
 * In real life, a consumer might be:
 *   - A worker sending email confirmations
 *   - A service processing payments
 *   - A logger writing events to a database
 *
 * The consumer registers a "handler" function.
 * When a message arrives, the handler runs.
 * The handler must call ack() or nack().
 */

class Consumer {
  constructor(broker, name = 'consumer') {
    this.broker = broker;
    this.name = name;
    this.processed = 0;
  }

  /**
   * Subscribe to a queue (point-to-point).
   * @param {string} queueName
   * @param {(message, meta) => void} handler — process the message
   *   Call meta.ack() when done, or meta.nack() to retry.
   */
  consumeFromQueue(queueName, handler) {
    this.broker.subscribeToQueue(queueName, (message, meta) => {
      console.log(`  [${this.name}] Processing: ${JSON.stringify(message)}`);
      try {
        handler(message, meta);
        this.processed++;
      } catch (err) {
        console.error(`  [${this.name}] Error processing message: ${err.message}`);
        meta.nack();
      }
    });
  }

  /**
   * Subscribe to a topic (pub/sub).
   * @param {string} topicName
   * @param {(message) => void} handler
   */
  consumeFromTopic(topicName, handler) {
    this.broker.subscribeToTopic(topicName, (message) => {
      console.log(`  [${this.name}] Received broadcast: ${JSON.stringify(message)}`);
      handler(message);
    });
  }
}

module.exports = Consumer;
