/**
 * CLI — Interactive command-line interface to play with the broker.
 *
 * Run:  node cli.js
 *
 * Commands:
 *   send  <queue> <message>     Send a message to a queue
 *   pub   <topic> <message>     Publish to a topic (broadcast)
 *   sub   <queue>               Subscribe to a queue (becomes a consumer)
 *   ssub  <topic>              Subscribe to a topic (becomes a subscriber)
 *   status                     Show broker status
 *   save                       Save messages to disk
 *   load                       Load messages from disk
 *   help                       Show this help
 *   quit                       Exit
 */

const readline = require('readline');
const Broker = require('./src/broker');
const Producer = require('./src/producer');
const Consumer = require('./src/consumer');
const Persistence = require('./src/persistence');

const broker = new Broker();
const producer = new Producer(broker, 'CLI-Producer');
const persist = new Persistence('broker-data.json');

const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout,
  prompt: 'broker> ',
});

function showHelp() {
  console.log(`
Commands:
  send  <queue> <message>     Send a message to a queue
  pub   <topic> <message>     Publish to a topic (broadcast)
  sub   <queue>               Subscribe to a queue (becomes a consumer)
  ssub  <topic>              Subscribe to a topic (becomes a subscriber)
  status                     Show broker status
  save                       Save messages to disk
  load                       Load messages from disk
  help                       Show this help
  quit                       Exit
`);
}

console.log('═══════════════════════════════════════════════════════');
console.log('  TOY MESSAGE BROKER — Interactive CLI');
console.log('═══════════════════════════════════════════════════════');
showHelp();
rl.prompt();

rl.on('line', (input) => {
  const parts = input.trim().split(/\s+/);
  const cmd = parts[0]?.toLowerCase();
  const arg1 = parts[1];
  const rest = parts.slice(2).join(' ');

  switch (cmd) {
    case 'send': {
      if (!arg1 || !rest) {
        console.log('Usage: send <queue> <message>');
        break;
      }
      producer.sendToQueue(arg1, rest);
      break;
    }
    case 'pub': {
      if (!arg1 || !rest) {
        console.log('Usage: pub <topic> <message>');
        break;
      }
      producer.sendToTopic(arg1, rest);
      break;
    }
    case 'sub': {
      if (!arg1) {
        console.log('Usage: sub <queue>');
        break;
      }
      const c = new Consumer(broker, `Consumer-${arg1}`);
      c.consumeFromQueue(arg1, (msg, meta) => {
        console.log(`  📦 Received: ${JSON.stringify(msg)}`);
        meta.ack();
      });
      break;
    }
    case 'ssub': {
      if (!arg1) {
        console.log('Usage: ssub <topic>');
        break;
      }
      const c = new Consumer(broker, `Subscriber-${arg1}`);
      c.consumeFromTopic(arg1, (msg) => {
        console.log(`  📡 Received: ${JSON.stringify(msg)}`);
      });
      break;
    }
    case 'status': {
      console.log(JSON.stringify(broker.status(), null, 2));
      break;
    }
    case 'save': {
      persist.save(broker.queues);
      break;
    }
    case 'load': {
      persist.load(broker.queues);
      break;
    }
    case 'help':
    case '?': {
      showHelp();
      break;
    }
    case 'quit':
    case 'exit': {
      console.log('Goodbye!');
      process.exit(0);
      break;
    }
    default: {
      if (cmd) console.log(`Unknown command: ${cmd}. Type "help" for commands.`);
    }
  }
  rl.prompt();
}).on('close', () => {
  console.log('\nGoodbye!');
  process.exit(0);
});
