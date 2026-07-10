import { WebSocketServer } from "ws";
import verifyOtp from "../apis/verifyOtp.js";
import { initKafkaBridge } from "../sockets/kafka.bridge.js";
import {
  unregisterFMSSocket,
  registerFMSSocket,
} from "../sockets/kafka.bridge.js";
import { getSocketCount } from "../sockets/socket.registry.js";
import db from "./db.js";

// Kafka producer
import {
  publishVehicleDisconnected,
  publishCommand,
  publishStateUpdate,
} from "../services/kafka/kafkaProducer.js";

// Packet creators (copy from APP backend or create shared)
const PACKET_TYPES = {
  VEHICLE_DISCONNECTED: "VEHICLE_DISCONNECTED",
  COMMAND: "COMMAND",
  STATE_UPDATE: "STATE_UPDATE",
};

export default function initWebSocket(server) {
  const wss = new WebSocketServer({ server });

  console.log("✅ FMS WebSocket server initialized");

  // Initialize Kafka bridge
  initKafkaBridge(wss);

  wss.on("connection", (socket) => {
    console.log("🔌 FMS Client connected");

    socket.vehicleId = null;
    socket.sessionId = null;

    socket.on("message", (msg) => {
      console.log("Received:", msg.toString());
      handleIncomingMessage(msg.toString(), socket, wss);
    });

    // socket.on("close", () => {
    //   console.log("🔌 FMS Client disconnected");

    //   if (socket.vehicleId) {
    //     unregisterFMSSocket(socket.vehicleId);

    //     // If socket was linked to a vehicle, publish disconnect
    //     if (socket.vehicleId && socket.sessionId) {
    //       const packet = {
    //         type: PACKET_TYPES.VEHICLE_DISCONNECTED,
    //         vehicleId: socket.vehicleId,
    //         sessionId: socket.sessionId,
    //         timestamp: Date.now(),
    //         reason: "fms_disconnect",
    //         source: "FMS",
    //       };

    //       publishVehicleDisconnected(packet).catch((err) =>
    //         console.error("Failed to publish FMS disconnect", err)
    //       );
    //     }
    //   }
    // });

    socket.on("close", () => {
      console.log("🔌 FMS Client disconnected");

      // 🔥 Unregister this specific socket
      if (socket.vehicleId) {
        unregisterFMSSocket(socket.vehicleId, socket); // Pass the socket instance

        // Note: Don't publish disconnect to Kafka unless ALL FMS portals close
        // The APP should stay connected even if one FMS portal closes
      }
    });

    // Optional: Ping/pong for connection health
    const pingInterval = setInterval(() => {
      if (socket.readyState === 1) {
        socket.send(
          JSON.stringify({ event: "ping", data: "Ping from FMS server" })
        );
      }
    }, 30000);

    socket.on("close", () => {
      clearInterval(pingInterval);
    });
  });

  return wss;
}

export function handleIncomingMessage(msg, socket, wss) {
  try {
    const data = JSON.parse(msg);

    switch (data.event) {
      case "verifyOtp":
        verifyOtp(data.data, socket, wss);
        break;

      case "sendCommand":
        handleSendCommand(data.data, socket);
        break;

      case "updateVehicleState":
        handleStateUpdate(data.data, socket);
        break;

      case "vehicleJoined":
        handleJoinVehicle(data.data, socket, wss);
        break;

      case "disconnectVehicle":
        handleDisconnectVehicle(data.data, socket);
        break;

      default:
        socket.send(
          JSON.stringify({
            event: "error",
            data: { message: "Unknown event" },
          })
        );
        break;
    }
  } catch (err) {
    console.log("JSON parse error:", err);
    socket.send(
      JSON.stringify({
        event: "error",
        data: { message: "Invalid JSON" },
      })
    );
  }
}

/**
 * Handle command from FMS Portal (e.g., horn, lights)
 */
function handleSendCommand(data, socket) {
  const { vehicleId, sessionId, command, params } = data;

  if (!vehicleId || !sessionId || !command) {
    socket.send(
      JSON.stringify({
        event: "error",
        data: { message: "Missing required fields" },
      })
    );
    return;
  }

  const packet = {
    type: PACKET_TYPES.COMMAND,
    vehicleId,
    sessionId,
    timestamp: Date.now(),
    command,
    params: params || {},
    commandId: `cmd_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`,
    source: "FMS",
  };

  publishCommand(packet)
    .then(() => {
      socket.send(
        JSON.stringify({
          event: "commandSent",
          data: { commandId: packet.commandId, command },
        })
      );
    })
    .catch((err) => {
      console.error("Failed to publish command", err);
      socket.send(
        JSON.stringify({
          event: "error",
          data: { message: "Failed to send command" },
        })
      );
    });
}

/**
 * Handle state update from FMS Portal
 */
function handleStateUpdate(data, socket) {
  const { vehicleId, sessionId, changes, triggeredBy } = data;

  const packet = {
    type: PACKET_TYPES.STATE_UPDATE,
    vehicleId,
    sessionId,
    timestamp: Date.now(),
    changes,
    fullState: null, // Will be populated by APP backend after DB update
    source: "FMS",
    triggeredBy: triggeredBy || "fms_update",
  };

  publishStateUpdate(packet)
    .then(() => {
      socket.send(
        JSON.stringify({
          event: "stateUpdateSent",
          data: { vehicleId, changes },
        })
      );
    })
    .catch((err) => {
      console.error("Failed to publish state update", err);
      socket.send(
        JSON.stringify({
          event: "error",
          data: { message: "Failed to update state" },
        })
      );
    });
}

/**
 * Handle manual disconnect from FMS Portal
 */
function handleDisconnectVehicle(data, socket) {
  const { vehicleId, sessionId } = data;

  const packet = {
    type: PACKET_TYPES.VEHICLE_DISCONNECTED,
    vehicleId,
    sessionId,
    timestamp: Date.now(),
    reason: "manual_fms_disconnect",
    source: "FMS",
  };

  publishVehicleDisconnected(packet)
    .then(() => {
      socket.send(
        JSON.stringify({
          event: "vehicleDisconnected",
          data: { vehicleId, message: "Vehicle disconnected successfully" },
        })
      );

      // Clean up socket registration
      unregisterFMSSocket(vehicleId);
      // Clear socket metadata
      socket.vehicleId = null;
      socket.sessionId = null;
    })
    .catch((err) => {
      console.error("Failed to publish disconnect", err);
    });
}

async function handleJoinVehicle(data, socket) {
  const { vehicleId } = data;

  if (!vehicleId) {
    socket.send(
      JSON.stringify({
        event: "error",
        data: { message: "Missing vehicleId" },
      })
    );
    return;
  }

  try {
    // Check if vehicle exists and is linked
    const { rows: sessionRows } = await db.query(
      "SELECT * FROM vehicle_sessions WHERE vehicle_id = $1 AND is_connection_established = true",
      [vehicleId]
    );

    if (sessionRows.length === 0) {
      socket.send(
        JSON.stringify({
          event: "error",
          data: { message: "Vehicle not linked or session not found" },
        })
      );
      return;
    }

    const session = sessionRows[0];
    const sessionId = session.session_id;

    // Get vehicle state
    const { rows: stateRows } = await db.query(
      "SELECT * FROM vehicle_state WHERE vehicle_id = $1",
      [vehicleId]
    );

    const vehicleState = stateRows[0] || {};

    console.log(`✅ FMS Portal joining vehicle: ${vehicleId}`);

    // 🔥 Register this socket for the vehicle
    registerFMSSocket(vehicleId, sessionId, socket, {
      vehicleState,
      vehicleSession: session,
    });

    // Attach metadata to socket
    socket.vehicleId = vehicleId;
    socket.sessionId = sessionId;

    // Send success response with vehicle data
    socket.send(
      JSON.stringify({
        event: "vehicleJoined",
        data: {
          vehicleId,
          sessionId,
          vehicleState,
          vehicleSession: session,
          message: "Joined vehicle successfully",
        },
      })
    );

    console.log(
      `✅ FMS Portal joined vehicle ${vehicleId} (total portals: ${getSocketCount(
        vehicleId
      )})`
    );
  } catch (err) {
    console.error("Error in handleJoinVehicle:", err);
    socket.send(
      JSON.stringify({
        event: "error",
        data: { error: "Failed to join vehicle" },
      })
    );
  }
}
