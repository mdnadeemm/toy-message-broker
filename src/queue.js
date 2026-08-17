/**
 * Queue — the heart of the message broker.
 *
 * A simple FIFO (First In, First Out) buffer.
 * Messages go in at the back, come out from the front.
 *
 * Think of it like a line at a coffee shop:
 *   - First person to get in line gets served first
 *   - New people join at the back
 */

class Queue {
  constructor(name) {
    this.name = name;
    this.messages = [];   // the actual storage
    this.consumers = [];  // who is listening to this queue
    this.ackTimeout = 30000; // 30s to acknowledge a message
    this.inFlight = new Map(); // messages being processed (not yet ack'd)
  }

  /**
   * Add a message to the back of the queue.
   * @param {*} message - anything (string, object, number...)
   * @returns {string} the message ID
   */
  enqueue(message) {
    const id = `msg_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
    const envelope = {
      id,
      payload: message,
      enqueuedAt: new Date().toISOString(),
      deliveryCount: 0,
    };
    this.messages.push(envelope);
    return id;
  }

  /**
   * Take the next message from the front of the queue.
   * The message is marked as "in-flight" until the consumer
   * acknowledges it. If not ack'd in time, it goes back in the queue.
   *
   * @returns {object|null} the message envelope, or null if empty
   */
  dequeue() {
    const envelope = this.messages.shift();
    if (!envelope) return null;

    envelope.deliveryCount++;
    this.inFlight.set(envelope.id, envelope);

    // Set a timeout: if not ack'd, put it back in the queue
    const timer = setTimeout(() => {
      if (this.inFlight.has(envelope.id)) {
        console.log(`  [TIMEOUT] Message ${envelope.id} not acknowledged, re-queuing`);
        this.inFlight.delete(envelope.id);
        this.messages.unshift(envelope); // put back at front
      }
    }, this.ackTimeout);

    // Don't let the timer keep the process alive forever
    timer.unref();

    return envelope;
  }

  /**
   * Acknowledge a message — "I processed it successfully, you can remove it."
   * @param {string} messageId
   * @returns {boolean} true if the message was found and ack'd
   */
  ack(messageId) {
    return this.inFlight.delete(messageId);
  }

  /**
   * Negatively acknowledge — "I failed, put it back."
   * @param {string} messageId
   * @returns {boolean}
   */
  nack(messageId) {
    const envelope = this.inFlight.get(messageId);
    if (!envelope) return false;
    this.inFlight.delete(messageId);
    this.messages.unshift(envelope); // put back at front for retry
    return true;
  }

  /**
   * How many messages are waiting to be consumed.
   */
  size() {
    return this.messages.length;
  }

  /**
   * How many messages are being processed right now.
   */
  inFlightCount() {
    return this.inFlight.size;
  }

  /**
   * Get all messages (for persistence).
   */
  getAllMessages() {
    return [...this.messages, ...this.inFlight.values()];
  }

  /**
   * Load messages back from disk (after a restart).
   */
  loadMessages(envelopes) {
    this.messages = envelopes;
    this.inFlight.clear();
  }
}

module.exports = Queue;
