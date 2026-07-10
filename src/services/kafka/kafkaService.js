import { connectProducer, connectConsumer } from "./kafkaClient.js";
import { startKafkaConsumer } from "./kafkaConsumer.js";
import logger from "../../utils/logger.js";

/**
 * Initialize Kafka - Connect producer and consumer
 */
export const initKafka = async () => {
  try {
    logger.info("🚀 Initializing Kafka...");

    // Connect producer first
    await connectProducer();

    // Connect consumer
    await connectConsumer();

    // Start consuming messages
    await startKafkaConsumer();

    logger.info("✅ Kafka initialized successfully");
  } catch (error) {
    logger.error("❌ Failed to initialize Kafka", error);
    throw error;
  }
};

export default initKafka;
