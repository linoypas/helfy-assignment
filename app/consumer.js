const { Kafka } = require('kafkajs');
const express = require('express');

const client = require('prom-client');
const app = express();

const PORT = process.env.METRICS_PORT || 3000;
const TOPIC = process.env.KAFKA_TOPIC || 'mysql.helfy-db.workers';
const BROKERS = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const OPERATIONS = { c: 'insert', u: 'update', d: 'delete', r: 'snapshot' };

const register = new client.Registry();

const parseEvent = (message, topic) => {
  if (!message.value) return null; // tombstone sent after a delete

  const event = JSON.parse(message.value.toString());
  const payload = event.payload || event; // with or without the schema envelope
  if (!payload.op) return null; // not a row change (e.g. schema change event)

  return {
    // topic is <server>.<database>.<table>, used as a fallback
    table: payload.source?.table || topic.split('.').pop(),
    operation: OPERATIONS[payload.op] || payload.op,
  };
};
const cdcEventsCounter = new client.Counter({
  name: 'cdc_events_total',
  help: 'Total number of consumed CDC events',
  labelNames: ['table', 'operation'],
  registers: [register],
});
const kafka = new Kafka({ clientId: 'cdc-metrics-consumer', brokers: BROKERS });

const consumer = kafka.consumer({ groupId: 'test-group' });
const runConsumer = async () => {
  await consumer.connect();
  console.log('Consumer connected');

  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      try {
        const parsed = parseEvent(message, topic);
        if (!parsed) return;

        cdcEventsCounter.inc(parsed);
        console.log(`Received ${parsed.operation} on table ${parsed.table}`);
      } catch (error) {
        console.error('Failed to process message:', error.message);
      }
    },
  });
};

app.get('/metrics', async (req, res) => {
  res.set('Content-Type', register.contentType);
  res.end(await register.metrics());
});

const server = app.listen(PORT, () => {
  console.log(`Metrics available at http://localhost:${PORT}/metrics`);
});

// ---------- Start / stop ----------
runConsumer().catch((error) => {
  console.error('Consumer failed:', error);
  process.exit(1);
});

const shutdown = async () => {
  await consumer.disconnect();
  server.close(() => process.exit(0));
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);