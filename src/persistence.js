/**
 * Persistence — saves and loads messages to/from a JSON file.
 *
 * Real brokers (RabbitMQ, Kafka) use sophisticated storage.
 * We just write a JSON file to disk so messages survive a restart.
 *
 * This is optional — the broker works fine without it (in-memory only).
 */

const fs = require('fs');
const path = require('path');

class Persistence {
  constructor(filePath = 'broker-data.json') {
    this.filePath = path.resolve(filePath);
  }

  /**
   * Save all queue messages to disk.
   * @param {Map} queues — the broker's queues map
   */
  save(queues) {
    const data = {};
    for (const [name, queue] of queues) {
      data[name] = queue.getAllMessages();
    }
    fs.writeFileSync(this.filePath, JSON.stringify(data, null, 2));
    console.log(`[PERSIST] Saved ${Object.keys(data).length} queues to ${this.filePath}`);
  }

  /**
   * Load messages from disk back into queues.
   * @param {Map} queues — the broker's queues map
   */
  load(queues) {
    if (!fs.existsSync(this.filePath)) {
      console.log('[PERSIST] No saved data found, starting fresh.');
      return;
    }
    const data = JSON.parse(fs.readFileSync(this.filePath, 'utf-8'));
    for (const [name, messages] of Object.entries(data)) {
      let queue = queues.get(name);
      if (!queue) {
        // Need to require Queue to create it
        const Queue = require('./queue');
        queue = new Queue(name);
        queues.set(name, queue);
      }
      queue.loadMessages(messages);
    }
    console.log(`[PERSIST] Loaded ${Object.keys(data).length} queues from ${this.filePath}`);
  }

  /**
   * Delete the persistence file (start fresh).
   */
  clear() {
    if (fs.existsSync(this.filePath)) {
      fs.unlinkSync(this.filePath);
      console.log('[PERSIST] Cleared saved data.');
    }
  }
}

module.exports = Persistence;
