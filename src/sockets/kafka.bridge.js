// /**
//  * FMS Kafka Bridge - Connects Kafka messages to WebSocket broadcasts
//  */

// import { registerHandler } from "../services/kafka/kafkaConsumer.js";
// import {
//   registerVehicleSocket,
//   getVehicleSocket,
//   removeVehicleSocket,
// } from "./socket.registry.js";

// // Packet types (copy from APP backend)
// const PACKET_TYPES = {
//   HEARTBEAT: "HEARTBEAT",
//   VEHICLE_LINKED: "VEHICLE_LINKED",
//   VEHICLE_DISCONNECTED: "VEHICLE_DISCONNECTED",
//   STATE_UPDATE: "STATE_UPDATE",
//   COMMAND: "COMMAND",
//   SESSION_CLEANUP: "SESSION_CLEANUP",
// };

// let wssInstance = null;

// /**
//  * Initialize Kafka-WebSocket bridge for FMS
//  */
// export const initKafkaBridge = (wss) => {
//   wssInstance = wss;

//   // Register handlers
//   registerHandler(PACKET_TYPES.HEARTBEAT, handleHeartbeatFromAPP);
//   registerHandler(PACKET_TYPES.VEHICLE_LINKED, handleVehicleLinkedFromAPP);
//   registerHandler(PACKET_TYPES.VEHICLE_DISCONNECTED, handleDisconnectFromAPP);
//   registerHandler(PACKET_TYPES.STATE_UPDATE, handleStateUpdateFromAPP);
//   registerHandler(PACKET_TYPES.SESSION_CLEANUP, handleSessionCleanup);

//   console.log("✅ FMS Kafka-WebSocket bridge initialized");
// };

// /**
//  * Register FMS Portal socket for a vehicle
//  */
// export const registerFMSSocket = (
//   vehicleId,
//   sessionId,
//   socket,
//   vehicleData
// ) => {
//   // Attach metadata to socket
//   socket.vehicleId = vehicleId;
//   socket.sessionId = sessionId;
//   socket.vehicleData = vehicleData;

//   registerVehicleSocket(vehicleId, socket);

//   console.log(`✅ Registered FMS Portal socket | vehicle=${vehicleId}`);
// };

// /**
//  * Unregister FMS Portal socket
//  */
// export const unregisterFMSSocket = (vehicleId) => {
//   removeVehicleSocket(vehicleId);
//   console.log(`🗑️ Unregistered FMS Portal socket | vehicle=${vehicleId}`);
// };

// /**
//  * Handle HEARTBEAT from APP
//  */
// const handleHeartbeatFromAPP = async (packet) => {
//   const { vehicleId, sessionId, location, timestamp } = packet;

//   console.log(`💓 Heartbeat from APP | vehicle=${vehicleId}`);

//   const socket = getVehicleSocket(vehicleId);

//   if (socket && socket.readyState === 1) {
//     // Send heartbeat update to FMS Portal
//     socket.send(
//       JSON.stringify({
//         event: "vehicleHeartbeat",
//         data: {
//           vehicleId,
//           sessionId,
//           location,
//           timestamp,
//           status: "online",
//         },
//       })
//     );
//   } else {
//     console.log(`⚠️ No FMS Portal socket found for vehicle: ${vehicleId}`);
//   }
// };

// /**
//  * Handle VEHICLE_LINKED from APP
//  * This is sent when DEVICE connects to APP backend
//  */
// const handleVehicleLinkedFromAPP = async (packet) => {
//   const { vehicleId, sessionId, vehicleState, vehicleSession } = packet;

//   console.log(`🔗 Vehicle linked from APP | vehicle=${vehicleId}`);

//   const socket = getVehicleSocket(vehicleId);

//   if (socket && socket.readyState === 1) {
//     // Notify FMS Portal that device is now connected
//     socket.send(
//       JSON.stringify({
//         event: "vehicleConnected",
//         data: {
//           vehicleId,
//           sessionId,
//           vehicleState,
//           vehicleSession,
//           message: "Device connected successfully",
//         },
//       })
//     );
//   }
// };

// /**
//  * Handle VEHICLE_DISCONNECTED from APP
//  */
// const handleDisconnectFromAPP = async (packet) => {
//   const { vehicleId, sessionId, reason } = packet;

//   console.log(
//     `🔴 Vehicle disconnected from APP | vehicle=${vehicleId} | reason=${reason}`
//   );

//   const socket = getVehicleSocket(vehicleId);

//   if (socket && socket.readyState === 1) {
//     // Notify FMS Portal that device disconnected
//     socket.send(
//       JSON.stringify({
//         event: "Vehicle disconnected from APP",
//         data: {
//           vehicleId,
//           sessionId,
//           reason,
//           message: "Device disconnected",
//         },
//       })
//     );
//   }

//   // Clean up socket registration
//   unregisterFMSSocket(vehicleId);
// };

// /**
//  * 🔥 Handle STATE_UPDATE from APP
//  * APP sends vehicle state changes that need to reflect in FMS Portal
//  */
// const handleStateUpdateFromAPP = async (packet) => {
//   const { vehicleId, sessionId, changes, fullState, triggeredBy } = packet;

//   console.log(
//     `📡 State update from APP | vehicle=${vehicleId} | trigger=${triggeredBy}`
//   );
//   console.log(`Changes:`, changes);

//   const socket = getVehicleSocket(vehicleId);

//   if (socket && socket.readyState === 1) {
//     // 🔥 Broadcast state changes to FMS Portal
//     socket.send(
//       JSON.stringify({
//         event: "vehicleStateUpdate",
//         data: {
//           vehicleId,
//           sessionId,
//           changes,
//           fullState,
//           triggeredBy,
//           timestamp: packet.timestamp,
//         },
//       })
//     );

//     console.log(`✅ State update sent to FMS Portal | vehicle=${vehicleId}`);
//   } else {
//     console.log(`⚠️ No FMS Portal socket found for vehicle: ${vehicleId}`);
//   }
// };

// /**
//  * Handle SESSION_CLEANUP from APP
//  * Heartbeat timeout or manual cleanup
//  */
// const handleSessionCleanup = async (packet) => {
//   const { vehicleId, sessionId, reason } = packet;

//   console.log(`🧹 Session cleanup | vehicle=${vehicleId} | reason=${reason}`);

//   const socket = getVehicleSocket(vehicleId);

//   if (socket && socket.readyState === 1) {
//     // Notify FMS Portal
//     socket.send(
//       JSON.stringify({
//         event: "sessionExpired",
//         data: {
//           vehicleId,
//           sessionId,
//           reason,
//           message: "Session expired due to inactivity",
//         },
//       })
//     );
//   }

//   // Clean up
//   unregisterFMSSocket(vehicleId);
// };

// export default initKafkaBridge;

/**
 * FMS Kafka Bridge - Connects Kafka messages to WebSocket broadcasts
 */

import { registerHandler } from "../services/kafka/kafkaConsumer.js";
import {
  registerVehicleSocket,
  removeVehicleSocket,
  broadcastToVehicle, // 🔥 Use broadcast instead of single socket
  getSocketCount,
} from "./socket.registry.js";
import db from "../config/db.js";

// Packet types
const PACKET_TYPES = {
  HEARTBEAT: "HEARTBEAT",
  VEHICLE_LINKED: "VEHICLE_LINKED",
  VEHICLE_DISCONNECTED: "VEHICLE_DISCONNECTED",
  STATE_UPDATE: "STATE_UPDATE",
  COMMAND: "COMMAND",
  SESSION_CLEANUP: "SESSION_CLEANUP",
};

let wssInstance = null;

/**
 * Initialize Kafka-WebSocket bridge for FMS
 */
export const initKafkaBridge = (wss) => {
  wssInstance = wss;

  // Register handlers
  registerHandler(PACKET_TYPES.HEARTBEAT, handleHeartbeatFromAPP);
  registerHandler(PACKET_TYPES.VEHICLE_LINKED, handleVehicleLinkedFromAPP);
  registerHandler(PACKET_TYPES.VEHICLE_DISCONNECTED, handleDisconnectFromAPP);
  registerHandler(PACKET_TYPES.STATE_UPDATE, handleStateUpdateFromAPP);
  registerHandler(PACKET_TYPES.SESSION_CLEANUP, handleSessionCleanup);

  console.log("✅ FMS Kafka-WebSocket bridge initialized");
};

/**
 * Register FMS Portal socket for a vehicle
 * Multiple portals can connect to same vehicle
 */
export const registerFMSSocket = (
  vehicleId,
  sessionId,
  socket,
  vehicleData
) => {
  // Attach metadata to socket
  socket.vehicleId = vehicleId;
  socket.sessionId = sessionId;
  socket.vehicleData = vehicleData;

  registerVehicleSocket(vehicleId, socket);

  const socketCount = getSocketCount(vehicleId);
  console.log(
    `✅ Registered FMS Portal socket | vehicle=${vehicleId} | total portals=${socketCount}`
  );
};

/**
 * Unregister FMS Portal socket
 */
export const unregisterFMSSocket = (vehicleId, socket) => {
  const removed = removeVehicleSocket(vehicleId, socket);
  if (removed) {
    const remaining = getSocketCount(vehicleId);
    console.log(
      `🗑️ Unregistered FMS Portal socket | vehicle=${vehicleId} | remaining portals=${remaining}`
    );
  }
};

/**
 * Handle HEARTBEAT from APP
 * 🔥 Broadcast to ALL FMS Portals viewing this vehicle
 */
const handleHeartbeatFromAPP = async (packet) => {
  const { vehicleId, sessionId, location, timestamp } = packet;

  console.log(
    `💓 Heartbeat from APP | vehicle=${vehicleId}| location=`,
    location
  );

  // 🔥 Update location in database
  if (location && location.lat && location.lng) {
    try {
      await db.query(
        `UPDATE vehicle_sessions 
           SET latitude = $1, longitude = $2, last_activity_at = NOW()
           WHERE vehicle_id = $3`,
        [location.lat, location.lng, vehicleId]
      );

      await db.query(
        `UPDATE vehicle_state 
           SET lat = $1, lng = $2, updated_at = NOW()
           WHERE vehicle_id = $3`,
        [location.lat, location.lng, vehicleId]
      );
    } catch (err) {
      console.error("Failed to update location:", err);
    }
  }

  // 🔥 Broadcast to ALL FMS Portals
  const sentCount = broadcastToVehicle(vehicleId, {
    event: "vehicleHeartbeat",
    data: {
      vehicleId,
      sessionId,
      location: location || { lat: null, lng: null },
      timestamp,
      status: "online",
    },
  });

  if (sentCount === 0) {
    console.log(`⚠️ No FMS Portal sockets found for vehicle: ${vehicleId}`);
  }
};

/**
 * Handle VEHICLE_LINKED from APP
 * 🔥 Broadcast to ALL FMS Portals
 */
const handleVehicleLinkedFromAPP = async (packet) => {
  const { vehicleId, sessionId, vehicleState, vehicleSession } = packet;

  console.log(`🔗 Vehicle linked from APP | vehicle=${vehicleId}`);

  // 🔥 Broadcast to ALL FMS Portals
  broadcastToVehicle(vehicleId, {
    event: "vehicleConnected",
    data: {
      vehicleId,
      sessionId,
      vehicleState,
      vehicleSession,
      message: "Device connected successfully",
    },
  });
};

/**
 * Handle VEHICLE_DISCONNECTED from APP
 * 🔥 Broadcast to ALL FMS Portals
 */
const handleDisconnectFromAPP = async (packet) => {
  const { vehicleId, sessionId, reason } = packet;

  console.log(
    `🔴 Vehicle disconnected from APP | vehicle=${vehicleId} | reason=${reason}`
  );

  // 🔥 Broadcast to ALL FMS Portals
  broadcastToVehicle(vehicleId, {
    event: "vehicleDisconnected",
    data: {
      vehicleId,
      sessionId,
      reason,
      message: "Device disconnected",
    },
  });

  await db.query(
    `UPDATE vehicle_sessions 
       SET is_connection_established = false, last_activity_at = NOW() 
       WHERE vehicle_id = $1`,
    [vehicleId]
  );

  // Note: Don't unregister sockets here - they're still open
  // They'll be cleaned up when the FMS Portal closes
};

/**
 * 🔥 Handle STATE_UPDATE from APP
 * Broadcast to ALL FMS Portals viewing this vehicle
 */
const handleStateUpdateFromAPP = async (packet) => {
  const { vehicleId, sessionId, changes, fullState, triggeredBy } = packet;

  console.log(
    `📡 State update from APP | vehicle=${vehicleId} | trigger=${triggeredBy}`
  );
  console.log(`Changes:`, changes);

  // 🔥 Broadcast to ALL FMS Portals
  const sentCount = broadcastToVehicle(vehicleId, {
    event: "vehicleStateUpdate",
    data: {
      vehicleId,
      sessionId,
      changes,
      fullState,
      triggeredBy,
      timestamp: packet.timestamp,
    },
  });

  if (sentCount > 0) {
    console.log(
      `✅ State update broadcasted to ${sentCount} FMS Portals | vehicle=${vehicleId}`
    );
  } else {
    console.log(`⚠️ No FMS Portal sockets found for vehicle: ${vehicleId}`);
  }
};

/**
 * Handle SESSION_CLEANUP from APP
 * 🔥 Broadcast to ALL FMS Portals
 */
const handleSessionCleanup = async (packet) => {
  const { vehicleId, sessionId, reason } = packet;

  console.log(`🧹 Session cleanup | vehicle=${vehicleId} | reason=${reason}`);

  // 🔥 Broadcast to ALL FMS Portals
  broadcastToVehicle(vehicleId, {
    event: "sessionExpired",
    data: {
      vehicleId,
      sessionId,
      reason,
      message: "Session expired due to inactivity",
    },
  });

  // Sockets will be cleaned up when portals close
};

export default initKafkaBridge;
