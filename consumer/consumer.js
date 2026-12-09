// Reads database change events (produced by Debezium) from Kafka,
// logs each one as JSON, and counts it for Prometheus.
const http = require('http');
const kafkajs = require('kafkajs');
const promClient = require('prom-client');

const KAFKA_BROKER = 'kafka:9092';
const TOPIC = 'cdc.events';
const METRICS_PORT = 65530;

const TABLES = ['users', 'todos'];
const OPERATIONS = ['insert', 'update', 'delete', 'snapshot'];


// ================= Logging =================


function hidePasswords(key, value) {
  if (key === 'password_hash') {
    return '***';
  }
  return value;
}

// Prints one log entry as a single JSON line
function log(entry) {
  entry.timestamp = new Date().toISOString();
  const line = JSON.stringify(entry, hidePasswords);
  console.log(line);
}


// ================= Prometheus metrics =================

const counter = new promClient.Counter({
  name: 'cdc_events_total',
  help: 'Number of CDC events consumed from Kafka',
  labelNames: ['table', 'operation'],
});


for (const table of TABLES) {
  for (const operation of OPERATIONS) {
    counter.inc({ table: table, operation: operation }, 0);
  }
}

// Prometheus calls this web server to read the current counter values
async function handleMetricsRequest(request, response) {
  const metricsText = await promClient.register.metrics();
  response.setHeader('Content-Type', promClient.register.contentType);
  response.end(metricsText);
}

const metricsServer = http.createServer(handleMetricsRequest);
metricsServer.listen(METRICS_PORT);


// ================= Handling one change event =================

function getOperationName(letter) {
  if (letter === 'c') {
    return 'insert';
  }
  if (letter === 'u') {
    return 'update';
  }
  if (letter === 'd') {
    return 'delete';
  }
  if (letter === 'r') {
    return 'snapshot'; 
  }
  return 'unknown';
}

function handleMessage(message) {
  const text = message.value.toString();
  const event = JSON.parse(text);

  const table = event.source.table;
  const operation = getOperationName(event.op);

  log({
    action: 'CDC_EVENT',
    table: table,
    operation: operation,
    before: event.before, 
    after: event.after,   
  });

  counter.inc({ table: table, operation: operation });
}


// ================= Kafka consumer =================

async function onMessage(payload) {
  try {
    handleMessage(payload.message);
  } catch (error) {
    log({ action: 'BAD_MESSAGE', error: error.message });
  }
}

async function main() {
  try {
    const kafka = new kafkajs.Kafka({
      clientId: 'cdc-consumer',
      brokers: [KAFKA_BROKER],
      logLevel: kafkajs.logLevel.WARN,
    });

    const consumer = kafka.consumer({ groupId: 'cdc-consumer-group' });

    await consumer.connect();
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true });
    log({ action: 'CONSUMER_STARTED', topic: TOPIC });

    await consumer.run({ eachMessage: onMessage });
  } catch (error) {
    log({ action: 'STARTUP_FAILED', error: error.message });
    process.exit(1);
  }
}

main();
