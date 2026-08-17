/**
 * Producer — a helper that sends messages to the broker.
 *
 * In real life, a producer might be:
 *   - A web server sending "order created" events
 *   - A sensor sending temperature readings
 *   - A user action triggering a notification
 *
 * Here it's just a thin wrapper around the broker's publish methods.
 */

class Producer {
  constructor(broker, name = 'producer') {
    this.broker = broker;
    this.name = name;
  }

  /**
   * Send a message to a specific queue (point-to-point).
   */
  sendToQueue(queueName, message) {
    return this.broker.publishToQueue(queueName, message);
  }

  /**
   * Broadcast a message to a topic (pub/sub).
   */
  sendToTopic(topicName, message) {
    this.broker.publishToTopic(topicName, message);
  }
}

module.exports = Producer;
