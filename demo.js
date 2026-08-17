/**
 * DEMO — See all message broker patterns in action.
 *
 * Run:  node demo.js
 *
 * This demo walks through:
 *   1. Point-to-Point (Work Queue) — one producer, two consumers share work
 *   2. Pub/Sub (Topic) — one producer, multiple subscribers all get the message
 *   3. Ack/Nack — how failed messages get retried
 *   4. Persistence — messages survive a restart
 */

const Broker = require('./src/broker');
const Producer = require('./src/producer');
const Consumer = require('./src/consumer');
const Persistence = require('./src/persistence');

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function run() {
  console.log('═══════════════════════════════════════════════════════');
  console.log('  TOY MESSAGE BROKER — DEMO');
  console.log('═══════════════════════════════════════════════════════\n');

  const broker = new Broker();

  // ─────────────────────────────────────────────────────
  // 1. POINT-TO-POINT (Work Queue)
  // ─────────────────────────────────────────────────────
  console.log('━━━ 1. POINT-TO-POINT (Work Queue) ━━━\n');
  console.log('Scenario: A coffee shop with 2 baristas (consumers).');
  console.log('Orders (messages) are distributed between them.\n');

  const producer = new Producer(broker, 'Coffee Shop');

  // Two baristas — each gets every OTHER order (round-robin)
  const barista1 = new Consumer(broker, 'Barista-Alice');
  const barista2 = new Consumer(broker, 'Barista-Bob');

  barista1.consumeFromQueue('orders', (msg, meta) => {
    console.log(`    ☕ Alice is making: ${msg.drink} for ${msg.customer}`);
    meta.ack(); // success!
  });

  barista2.consumeFromQueue('orders', (msg, meta) => {
    console.log(`    ☕ Bob is making: ${msg.drink} for ${msg.customer}`);
    meta.ack();
  });

  // Send 4 orders — they'll be split between Alice and Bob
  producer.sendToQueue('orders', { drink: 'Latte', customer: 'John' });
  producer.sendToQueue('orders', { drink: 'Espresso', customer: 'Jane' });
  producer.sendToQueue('orders', { drink: 'Cappuccino', customer: 'Mike' });
  producer.sendToQueue('orders', { drink: 'Mocha', customer: 'Lisa' });

  await sleep(500);
  console.log(`\n  Result: Alice processed ${barista1.processed}, Bob processed ${barista2.processed}`);
  console.log(`  Each order was handled by exactly ONE barista.\n`);

  // ─────────────────────────────────────────────────────
  // 2. PUB/SUB (Topic)
  // ─────────────────────────────────────────────────────
  console.log('━━━ 2. PUB/SUB (Topic Broadcast) ━━━\n');
  console.log('Scenario: A news channel. ALL subscribers get every news item.\n');

  const newsProducer = new Producer(broker, 'News Desk');

  const phone = new Consumer(broker, 'Phone-App');
  const email = new Consumer(broker, 'Email-Service');
  const push = new Consumer(broker, 'Push-Notification');

  phone.consumeFromTopic('breaking-news', (msg) => {
    console.log(`    📱 Phone app shows: "${msg}"`);
  });
  email.consumeFromTopic('breaking-news', (msg) => {
    console.log(`    📧 Email sent with subject: "${msg}"`);
  });
  push.consumeFromTopic('breaking-news', (msg) => {
    console.log(`    🔔 Push notification: "${msg}"`);
  });

  console.log('');
  newsProducer.sendToTopic('breaking-news', 'Earthquake detected in Tokyo!');
  await sleep(100);
  console.log('\n  All 3 subscribers received the SAME message.\n');

  // ─────────────────────────────────────────────────────
  // 3. ACK / NACK (Retry on failure)
  // ─────────────────────────────────────────────────────
  console.log('━━━ 3. ACK / NACK (Retry on Failure) ━━━\n');
  console.log('Scenario: A consumer fails to process a message.');
  console.log('It nacks it, and the broker re-delivers it.\n');

  let attempt = 0;
  const flakyConsumer = new Consumer(broker, 'Flaky-Worker');

  flakyConsumer.consumeFromQueue('retry-queue', (msg, meta) => {
    attempt++;
    console.log(`    Attempt ${attempt}: processing "${msg}"`);
    if (attempt < 3) {
      console.log(`    ❌ Failed! Sending NACK to retry...`);
      meta.nack(); // put it back
    } else {
      console.log(`    ✅ Success on attempt ${attempt}! Sending ACK.`);
      meta.ack();
    }
  });

  producer.sendToQueue('retry-queue', 'important-task');
  await sleep(1000);
  console.log(`\n  Message was retried ${attempt} times before succeeding.\n`);

  // ─────────────────────────────────────────────────────
  // 4. PERSISTENCE (Survive Restart)
  // ─────────────────────────────────────────────────────
  console.log('━━━ 4. PERSISTENCE (Survive Restart) ━━━\n');
  console.log('Scenario: Messages are saved to disk. Even if the broker');
  console.log('restarts, unprocessed messages are still there.\n');

  const persist = new Persistence('broker-data.json');
  persist.clear(); // start fresh

  // Create a queue with no consumers, send messages, save, "restart"
  producer.sendToQueue('persistent-queue', 'message-1');
  producer.sendToQueue('persistent-queue', 'message-2');
  producer.sendToQueue('persistent-queue', 'message-3');

  console.log('  Saving to disk...');
  persist.save(broker.queues);

  console.log('  Simulating restart...');
  const newBroker = new Broker();
  persist.load(newBroker.queues);

  const queue = newBroker.getQueue('persistent-queue');
  console.log(`  After restart, queue has ${queue.size()} messages waiting.`);
  console.log('  Messages survived the restart! ✅\n');

  // Clean up
  persist.clear();

  // ─────────────────────────────────────────────────────
  // FINAL STATUS
  // ─────────────────────────────────────────────────────
  console.log('━━━ FINAL BROKER STATUS ━━━\n');
  console.log(JSON.stringify(broker.status(), null, 2));
  console.log('\n═══════════════════════════════════════════════════════');
  console.log('  DEMO COMPLETE! Try the interactive CLI: node cli.js');
  console.log('═══════════════════════════════════════════════════════\n');
}

run().catch(console.error);
