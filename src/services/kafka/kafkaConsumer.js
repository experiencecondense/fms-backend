import { consumer } from "./kafkaClient.js";
import dotenv from "dotenv";

dotenv.config();

const KAFKA_TOPICS = {
  APP_TO_FMS: process.env.KAFKA_TOPIC_APP_TO_FMS || "app-to-fms-events",
};

// Message handlers
let messageHandlers = {};

/**
 * Register message handler for specific packet type
 */
export const registerHandler = (packetType, handler) => {
  messageHandlers[packetType] = handler;
  console.log(`Registered Kafka handler for type: ${packetType}`);
};

/**
 * Start consuming messages from APP backend
 */
export const startKafkaConsumer = async () => {
  try {
    // Subscribe to APP-to-FMS topic
    await consumer.subscribe({
      topic: KAFKA_TOPICS.APP_TO_FMS,
      fromBeginning: false,
    });

    console.log(`✅ Subscribed to Kafka topic: ${KAFKA_TOPICS.APP_TO_FMS}`);

    // Start consuming
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        // console.log(
        //   `📥 Received from Kafka | topic=${topic} | type=${message.value.type}`,
        //   {
        //     vehicleId: message.value.vehicleId,
        //     sessionId: message.value.sessionId,
        //     partition,
        //     offset: message.offset,
        //   }
        // );
        try {
          const value = message.value.toString();
          const packet = JSON.parse(value);

          if (!packet || !packet.type) {
            console.warn("Invalid packet received from Kafka");
            return;
          }

          console.log(
            `📥 Received from Kafka | topic=${topic} | type=${packet.type}`,
            {
              vehicleId: packet.vehicleId,
              sessionId: packet.sessionId,
              partition,
              offset: message.offset,
            }
          );

          // Route to appropriate handler
          const handler = messageHandlers[packet.type];

          if (handler) {
            await handler(packet);
          } else {
            console.warn(
              `No handler registered for packet type: ${packet.type}`
            );
          }
        } catch (error) {
          console.error("Error processing Kafka message", {
            error: error.message,
            topic,
            partition,
            offset: message.offset,
          });
        }
      },
    });

    console.log("✅ Kafka consumer started successfully");
  } catch (error) {
    console.error("❌ Failed to start Kafka consumer", error);
    throw error;
  }
};

export default {
  registerHandler,
  startKafkaConsumer,
};
