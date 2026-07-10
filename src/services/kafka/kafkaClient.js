import { Kafka } from "kafkajs";

const KAFKA_BROKERS = process.env.KAFKA_BROKERS?.split(",") || [
  "localhost:9092",
];
const KAFKA_CLIENT_ID = process.env.KAFKA_CLIENT_ID || "fms-backend";

console.log(`Initializing Kafka client: ${KAFKA_CLIENT_ID}`);
console.log(`Kafka brokers: ${KAFKA_BROKERS.join(", ")}`);

const kafka = new Kafka({
  clientId: KAFKA_CLIENT_ID,
  brokers: KAFKA_BROKERS,
  retry: {
    initialRetryTime: 300,
    retries: 8,
  },
  connectionTimeout: 10000,
  requestTimeout: 30000,
});

export const producer = kafka.producer({
  allowAutoTopicCreation: true,
  transactionTimeout: 30000,
});

export const consumer = kafka.consumer({
  groupId: "fms-backend-consumer-group" + Date.now(),
  sessionTimeout: 40000,
  heartbeatInterval: 30000,
});

// Connection state
let producerConnected = false;
let consumerConnected = false;

// Connect producer
export const connectProducer = async () => {
  if (producerConnected) {
    console.warn("Kafka producer already connected");
    return;
  }

  try {
    await producer.connect();
    producerConnected = true;
    console.log("✅ Kafka producer connected");
  } catch (error) {
    console.error("❌ Failed to connect Kafka producer", error);
    throw error;
  }
};

// Connect consumer
export const connectConsumer = async () => {
  if (consumerConnected) {
    console.warn("Kafka consumer already connected");
    return;
  }

  try {
    await consumer.connect();
    consumerConnected = true;
    console.log("✅ Kafka consumer connected");
  } catch (error) {
    console.error("❌ Failed to connect Kafka consumer", error);
    throw error;
  }
};

// Disconnect gracefully
export const disconnectKafka = async () => {
  try {
    if (producerConnected) {
      await producer.disconnect();
      producerConnected = false;
      console.log("Kafka producer disconnected");
    }

    if (consumerConnected) {
      await consumer.disconnect();
      consumerConnected = false;
      console.log("Kafka consumer disconnected");
    }
  } catch (error) {
    console.error("Error disconnecting Kafka", error);
  }
};

// Handle graceful shutdown
process.on("SIGINT", disconnectKafka);
// process.on("SIGTERM", disconnectKafka);

export default kafka;
