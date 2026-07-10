// import db from "../config/db.js";

// export async function getAllVehicles(req, res) {
//   try {
//     const { rows } = await db.query(`
//       SELECT
//         vs.id AS session_db_id,
//         vs.vehicle_id,
//         vs.session_id,
//         vs.is_system_vehicle,
//         vs.latitude,
//         vs.longitude,
//         vs.city,
//         vs.state,
//         vs.country,
//         vs.last_activity_at,
//         vs.is_connection_established,

//         vst.id AS state_id,
//         vst.ignition_state,
//         vst.engine_state,
//         vst.ac_state,
//         vst.lights_state,
//         vst.horn_state,
//         vst.music_state,
//         vst.tyre_pressure_state,
//         vst.dtc_state,
//         vst.sos_state,
//         vst.created_at,
//         vst.updated_at

//       FROM vehicle_sessions vs
//       LEFT JOIN vehicle_state vst
//         ON vs.session_id = vst.session_id
//       ORDER BY vs.created_at ASC
//     `);

//     const vehicles = rows.map((v) => ({
//       id: v.state_id || null,
//       vehicle_number: v.vehicle_id,

//       location: v.city ? `${v.city}, ${v.state}` : "Location Updating...",

//       lat: v.latitude,
//       lng: v.longitude,

//       lastUpdated: v.last_activity_at,
//       isOnline: v.is_connection_established,

//       ignition: v.ignition_state || false,
//       engine: v.engine_state || false,
//       ac: v.ac_state || false,
//       headlights: v.lights_state === "ON",
//       emergency: v.sos_state || false,

//       horn: !!v.horn_state,
//       music: v.music_state || false,
//       tyre_pressure: v.tyre_pressure_state,

//       dtc_engine: v.dtc_state?.engine || false,
//       dtc_oil: v.dtc_state?.oil || false,
//       dtc_fuel: v.dtc_state?.fuel || false,

//       isSystemVehicle: v.is_system_vehicle,
//     }));

//     res.json({ vehicles });
//   } catch (err) {
//     console.error(err);
//     res.status(500).json({ error: "Internal server error" });
//   }
// }

import db from "../config/db.js";

export async function getAllVehicles(req, res) {
  try {
    // 🔥 Only get vehicles that are currently linked
    const { rows } = await db.query(
      `SELECT 
        vs.vehicle_id,
        vs.session_id,
        vs.is_connection_established,
        vs.latitude,
        vs.longitude,
        vs.city,
        vs.state,
        vs.country,
        vs.last_activity_at,
        vst.ignition_state,
        vst.engine_state,
        vst.lights_state,
        vst.ac_state,
        vst.sos_state,
        vst.dtc_state
       FROM vehicle_sessions vs
       LEFT JOIN vehicle_state vst ON vs.vehicle_id = vst.vehicle_id
       WHERE vs.is_connection_established = true
       ORDER BY vs.last_activity_at DESC`
    );

    const vehicles = rows.map((row) => ({
      vehicle_number: row.vehicle_id,
      session_id: row.session_id,
      location: `${row.city || "Unknown"}, ${row.state || ""}`,
      lat: row.latitude || 20.5937,
      lng: row.longitude || 78.9629,
      lastUpdated: getTimeAgo(row.last_activity_at),
      isOnline: isRecentActivity(row.last_activity_at), // 🔥 Check if active in last 3 minutes
      ignition: row.ignition_state || false,
      engine: row.engine_state || false,
      headlights: row.lights_state === "LOW" || row.lights_state === "HIGH",
      ac: row.ac_state || false,
      emergency: row.sos_state || false,
      dtc_engine: row.dtc_state?.engine || false,
      dtc_oil: row.dtc_state?.oil || false,
      dtc_fuel: row.dtc_state?.fuel || false,
    }));

    res.json({ vehicles });
  } catch (err) {
    console.error("Error fetching vehicles:", err);
    res.status(500).json({ error: "Internal server error" });
  }
}

// 🔥 Helper: Check if vehicle is online (heartbeat within 3 minutes)
function isRecentActivity(lastActivityAt) {
  if (!lastActivityAt) return false;
  const threeMinutesAgo = new Date(Date.now() - 3 * 60 * 1000);
  return new Date(lastActivityAt) > threeMinutesAgo;
}

// Helper: Convert timestamp to "X mins ago"
function getTimeAgo(timestamp) {
  if (!timestamp) return "Unknown";
  const seconds = Math.floor((Date.now() - new Date(timestamp)) / 1000);
  if (seconds < 60) return "Just now";
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes} min${minutes > 1 ? "s" : ""} ago`;
  const hours = Math.floor(minutes / 60);
  return `${hours} hour${hours > 1 ? "s" : ""} ago`;
}
