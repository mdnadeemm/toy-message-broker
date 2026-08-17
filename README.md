# Toy Message Broker

A minimal message broker built from scratch in Node.js — **zero dependencies**.

## What is a Message Broker?

A message broker is a middleman between **producers** (who send messages) and
**consumers** (who receive messages). Instead of talking directly to each other:

```
Producer ──→ Broker ──→ Consumer
```

The broker holds messages in **queues** until consumers are ready to process them.

### Why use one?

| Without a broker              | With a broker                         |
| ----------------------------- | ------------------------------------- |
| Producer must know consumer   | Producer doesn't know who consumes    |
| If consumer is down, data lost | Broker stores messages until ready   |
| Hard to scale consumers       | Just add more consumers to same queue |
| Tight coupling                | Loose coupling                        |

## Core Concepts (in this project)

| Concept     | File                | Meaning                                        |
| ----------- | ------------------- | ---------------------------------------------- |
| **Queue**       | `src/queue.js`      | FIFO buffer that stores messages               |
| **Broker**      | `src/broker.js`     | Manages queues, routes messages                |
| **Producer**    | `src/producer.js`  | Sends messages to a queue                      |
| **Consumer**    | `src/consumer.js`  | Receives messages from a queue                 |
| **Topic/Pub-Sub** | `src/broker.js`  | One message → many subscribers (broadcast)     |
| **Persistence** | `src/persistence.js` | Saves messages to disk so they survive restart |

## Patterns Demonstrated

1. **Point-to-Point (Work Queue)** — One producer, multiple consumers share the work.
   Each message is handled by exactly ONE consumer.

2. **Pub/Sub (Topic)** — One producer, many subscribers.
   Every subscriber gets a copy of every message.

## How to Run

```bash
# Interactive demo — runs everything at once
node demo.js

# Or use the interactive CLI
node cli.js
```

## File Structure

```
message-broker/
├── src/
│   ├── queue.js         # The Queue class (FIFO buffer)
│   ├── broker.js        # The Broker class (manages queues & topics)
│   ├── persistence.js   # Saves/loads messages to/from disk
│   ├── producer.js      # Helper to send messages
│   └── consumer.js      # Helper to receive messages
├── demo.js              # See all patterns in action
├── cli.js               # Interactive CLI to play with the broker
└── README.md           # This file
```
