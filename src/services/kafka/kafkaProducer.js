import { producer } from "./kafkaClient.js";
import dotenv from "dotenv";

dotenv.config();

// Use the same topics file from APP backend (copy it to FMS)
const KAFKA_TOPICS = {
  FMS_TO_APP: process.env.KAFKA_TOPIC_FMS_TO_APP || "fms-to-app-events",
  APP_TO_FMS: process.env.KAFKA_TOPIC_APP_TO_FMS || "app-to-fms-events",
};

/**
 * Publish message to Kafka topic
 */
const publishToKafka = async (topic, message, key = null) => {
  try {
    const payload = {
      topic,
      messages: [
        {
          key: key || message.vehicleId || null,
          value: JSON.stringify(message),
          timestamp: Date.now().toString(),
        },
      ],
    };

    const result = await producer.send(payload);

    console.log("payload", payload);
    console.log("result", result);

    console.log(
      `📤 Published to Kafka | topic=${topic} | type=${message.type}`,
      {
        partition: result[0].partition,
        offset: result[0].offset,
      }
    );

    return result;
  } catch (error) {
    console.error(`❌ Failed to publish to Kafka | topic=${topic}`, error);
    throw error;
  }
};

/**
 * Publish vehicle linked event to APP
 */
export const publishVehicleLinked = async (packet) => {
  return publishToKafka(KAFKA_TOPICS.FMS_TO_APP, packet, packet.vehicleId);
};

/**
 * Publish vehicle disconnected event to APP
 */
export const publishVehicleDisconnected = async (packet) => {
  return publishToKafka(KAFKA_TOPICS.FMS_TO_APP, packet, packet.vehicleId);
};

/**
 * Publish state update to APP
 */
export const publishStateUpdate = async (packet) => {
  return publishToKafka(KAFKA_TOPICS.FMS_TO_APP, packet, packet.vehicleId);
};

/**
 * Publish command to APP
 */
export const publishCommand = async (packet) => {
  return publishToKafka(KAFKA_TOPICS.FMS_TO_APP, packet, packet.vehicleId);
};

export default publishToKafka;
