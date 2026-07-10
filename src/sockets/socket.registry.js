/**
 * Socket Registry for FMS Backend
 * Keeps track of connected FMS Portal sockets by vehicleId
 * SUPPORTS MULTIPLE PORTALS PER VEHICLE
 */

const vehicleSockets = new Map(); // vehicleId -> Set of sockets

/**
 * Register a socket for a vehicle
 * Multiple FMS Portals can connect to the same vehicle
 */
export function registerVehicleSocket(vehicleId, socket) {
  if (!vehicleSockets.has(vehicleId)) {
    vehicleSockets.set(vehicleId, new Set());
  }

  vehicleSockets.get(vehicleId).add(socket);

  console.log(`✅ Registered socket for vehicle: ${vehicleId}`);
  console.log(
    `📊 Total FMS portals for vehicle ${vehicleId}: ${
      vehicleSockets.get(vehicleId).size
    }`
  );
  console.log(`📊 Total vehicles with FMS connections: ${vehicleSockets.size}`);
}

/**
 * Get ALL sockets for a vehicle (returns Set)
 */
export function getVehicleSockets(vehicleId) {
  return vehicleSockets.get(vehicleId) || new Set();
}

/**
 * Get a single socket (for backward compatibility, returns first socket)
 */
export function getVehicleSocket(vehicleId) {
  const sockets = vehicleSockets.get(vehicleId);
  if (sockets && sockets.size > 0) {
    return sockets.values().next().value;
  }
  return null;
}

/**
 * Remove a specific socket for a vehicle
 */
export function removeVehicleSocket(vehicleId, socket) {
  const sockets = vehicleSockets.get(vehicleId);

  if (sockets) {
    const removed = sockets.delete(socket);

    // If no more sockets for this vehicle, remove the vehicle entry
    if (sockets.size === 0) {
      vehicleSockets.delete(vehicleId);
      console.log(`🗑️ Removed last socket for vehicle: ${vehicleId}`);
    } else {
      console.log(
        `🗑️ Removed one socket for vehicle: ${vehicleId} (${sockets.size} remaining)`
      );
    }

    console.log(
      `📊 Total vehicles with FMS connections: ${vehicleSockets.size}`
    );
    return removed;
  }

  return false;
}

/**
 * Broadcast message to ALL FMS Portals connected to a vehicle
 */
export function broadcastToVehicle(vehicleId, message) {
  const sockets = vehicleSockets.get(vehicleId);

  if (!sockets || sockets.size === 0) {
    console.log(`⚠️ No FMS Portal sockets found for vehicle: ${vehicleId}`);
    return 0;
  }

  let sentCount = 0;
  sockets.forEach((socket) => {
    if (socket.readyState === 1) {
      // WebSocket.OPEN
      socket.send(JSON.stringify(message));
      sentCount++;
    }
  });

  console.log(
    `📡 Broadcasted to ${sentCount}/${sockets.size} FMS Portals for vehicle: ${vehicleId}`
  );
  return sentCount;
}

/**
 * Check if vehicle has connected sockets
 */
export function hasVehicleSocket(vehicleId) {
  const sockets = vehicleSockets.get(vehicleId);
  return sockets && sockets.size > 0;
}

/**
 * Get all registered vehicle IDs
 */
export function getAllVehicleIds() {
  return Array.from(vehicleSockets.keys());
}

/**
 * Get total socket count for a vehicle
 */
export function getSocketCount(vehicleId) {
  const sockets = vehicleSockets.get(vehicleId);
  return sockets ? sockets.size : 0;
}

/**
 * Get stats for debugging
 */
export function getStats() {
  const stats = {
    totalVehicles: vehicleSockets.size,
    vehicleDetails: [],
  };

  vehicleSockets.forEach((sockets, vehicleId) => {
    stats.vehicleDetails.push({
      vehicleId,
      socketCount: sockets.size,
    });
  });

  return stats;
}

export default {
  registerVehicleSocket,
  getVehicleSocket,
  getVehicleSockets,
  removeVehicleSocket,
  broadcastToVehicle,
  hasVehicleSocket,
  getAllVehicleIds,
  getSocketCount,
  getStats,
};
