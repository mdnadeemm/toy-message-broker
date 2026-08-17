/**
 * Broker — the middleman that manages queues and topics.
 *
 * The broker is the central hub. Producers send messages TO the broker.
 * Consumers receive messages FROM the broker.
 *
 * The broker supports two patterns:
 *
 * 1. QUEUE (Point-to-Point / Work Queue)
 *    - Multiple consumers can attach to a queue
 *    - Each message is delivered to exactly ONE consumer
 *    - Messages are distributed round-robin
 *
 * 2. TOPIC (Pub/Sub)
 *    - Multiple subscribers can attach to a topic
 *    - Each message is delivered to ALL subscribers
 *    - Like a radio broadcast
 */

const Queue = require('./queue');

class Broker {
  constructor() {
    this.queues = new Map();   // name → Queue
    this.topics = new Map();    // name → [callback, callback, ...]
  }

  // ──────────────────────────────────────────────
  // QUEUE methods (Point-to-Point)
  // ──────────────────────────────────────────────

  /**
   * Get or create a queue by name.
   */
  getQueue(name) {
    if (!this.queues.has(name)) {
      this.queues.set(name, new Queue(name));
    }
    return this.queues.get(name);
  }

  /**
   * Producer: send a message to a queue.
   * @param {string} queueName
   * @param {*} message
   * @returns {string} message ID
   */
  publishToQueue(queueName, message) {
    const queue = this.getQueue(queueName);
    const id = queue.enqueue(message);
    console.log(`[BROKER] → Queue "${queueName}" received: ${JSON.stringify(message)}`);
    this._dispatchQueue(queueName);
    return id;
  }

  /**
   * Consumer: subscribe to a queue.
   * The callback is called whenever a message arrives.
   * @param {string} queueName
   * @param {(message, meta) => {ack, nack}} callback
   */
  subscribeToQueue(queueName, callback) {
    const queue = this.getQueue(queueName);
    queue.consumers.push(callback);
    console.log(`[BROKER] Consumer subscribed to queue "${queueName}"`);
    this._dispatchQueue(queueName);
  }

  /**
   * Internal: deliver messages to waiting consumers (round-robin).
   */
  _dispatchQueue(queueName) {
    const queue = this.queues.get(queueName);
    if (!queue || queue.consumers.length === 0) return;

    while (queue.size() > 0 && queue.consumers.length > 0) {
      const envelope = queue.dequeue();
      if (!envelope) break;

      // Round-robin: pick the next consumer
      const consumer = queue.consumers.shift();
      queue.consumers.push(consumer); // rotate

      // Give the consumer the message + ack/nack helpers
      consumer(envelope.payload, {
        id: envelope.id,
        deliveryCount: envelope.deliveryCount,
        ack: () => queue.ack(envelope.id),
        nack: () => queue.nack(envelope.id),
      });
    }
  }

  // ──────────────────────────────────────────────
  // TOPIC methods (Pub/Sub)
  // ──────────────────────────────────────────────

  /**
   * Get or create a topic.
   */
  getTopic(name) {
    if (!this.topics.has(name)) {
      this.topics.set(name, []);
    }
    return this.topics.get(name);
  }

  /**
   * Producer: publish a message to a topic.
   * ALL subscribers receive a copy.
   * @param {string} topicName
   * @param {*} message
   */
  publishToTopic(topicName, message) {
    const subscribers = this.getTopic(topicName);
    console.log(`[BROKER] → Topic "${topicName}" broadcast to ${subscribers.length} subscribers: ${JSON.stringify(message)}`);
    for (const subscriber of subscribers) {
      subscriber(message);
    }
  }

  /**
   * Consumer: subscribe to a topic.
   * @param {string} topicName
   * @param {(message) => void} callback
   */
  subscribeToTopic(topicName, callback) {
    const subscribers = this.getTopic(topicName);
    subscribers.push(callback);
    console.log(`[BROKER] Subscriber added to topic "${topicName}" (total: ${subscribers.length})`);
  }

  // ──────────────────────────────────────────────
  // Info / Debug
  // ──────────────────────────────────────────────

  status() {
    const queueInfo = {};
    for (const [name, queue] of this.queues) {
      queueInfo[name] = {
        pending: queue.size(),
        inFlight: queue.inFlightCount(),
        consumers: queue.consumers.length,
      };
    }
    const topicInfo = {};
    for (const [name, subs] of this.topics) {
      topicInfo[name] = { subscribers: subs.length };
    }
    return { queues: queueInfo, topics: topicInfo };
  }
}

module.exports = Broker;
