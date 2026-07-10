// import app from "./app.js";
// import http from "http";
// import logger from "./utils/logger.js";
// import { initDB } from "./config/db.js";
// import initWebSocket from "./config/ws.js";

// const PORT = process.env.PORT || 4000;
// const server = http.createServer(app);
// const wss = initWebSocket(server);

// server.listen(PORT, async () => {
//   await initDB();
//   logger.info(`🚀 Server ready at http://localhost:${PORT}`);
//   logger.info(`🚀 WebSocket server ready at ws://localhost:${PORT}`);
// });

import http from "http";
import app from "./app.js";
import initWebSocket from "./config/ws.js";
import initKafka from "./services/kafka/kafkaService.js";

const PORT = process.env.PORT || 4000;

const server = http.createServer(app);

// Initialize WebSocket server
const wss = initWebSocket(server);

// Initialize Kafka
initKafka()
  .then(() => {
    console.log("✅ Kafka ready");
  })
  .catch((error) => {
    console.error("❌ Kafka initialization failed", error);
    console.warn(
      "⚠️ Server starting without Kafka - some features may not work"
    );
  });

server.listen(PORT, () => {
  console.log(`🚀 FMS Server running on port ${PORT}`);
  console.log(`📡 WebSocket server ready`);
});

// Graceful shutdown
process.on("SIGINT", () => {
  console.log("SIGINT received, closing server...");
  server.close(() => {
    console.log("Server closed");
    process.exit(0);
  });
});
