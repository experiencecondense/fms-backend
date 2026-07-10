// import db from "../config/db.js";

// export async function verifyOtp(req, res) {
//   let otp = req.body.otp;
//   let vehicleId = req.body.vehicleId;
//   let attemptsCrrossed = false;

//   console.log("otp>> ", otp);
//   console.log("vehicleId>> ", vehicleId);

//   try {
//     const { rows } = await db.query(
//       "SELECT * FROM vehicle_sessions WHERE vehicle_id = $1 AND otp = $2",
//       [vehicleId, otp]
//     );
//     console.log("rows>> ", rows);

//     if (rows.length == 0 || rows[0].otp != otp || rows[0].otp == null) {
//       try {
//         await db.query(
//           "UPDATE vehicle_sessions SET attempt_count = attempt_count + 1 WHERE vehicle_id = $1",
//           [vehicleId]
//         );
//         const { rows } = await db.query(
//           "SELECT * FROM vehicle_sessions WHERE vehicle_id = $1",
//           [vehicleId]
//         );
//         if (rows[0].attempt_count == 3) {
//           await db.query("DELETE FROM vehicle_sessions WHERE vehicle_id = $1", [
//             vehicleId,
//           ]);
//           await db.query("DELETE FROM vehicle_state WHERE vehicle_id = $1", [
//             vehicleId,
//           ]);
//           attemptsCrrossed = true;
//           return res.status(400).json({
//             error: "Maximum attempts reached, please link different vehicle",
//             attemptsCrrossed,
//           });
//         }
//       } catch (err) {
//         console.error(err);
//         res.status(500).json({ error: "Internal server error" });
//       }
//       return res.status(400).json({ error: "Invalid OTP" });
//     }

//     const VehicleData = await db.query(
//       "SELECT * FROM vehicle_state WHERE vehicle_id = $1",
//       [vehicleId]
//     );
//     await db.query(
//       "UPDATE vehicle_sessions SET attempt_count = 0, is_connection_established = true WHERE vehicle_id = $1",
//       [vehicleId]
//     );

//     const VehicleSessionData = await db.query(
//       "SELECT * FROM vehicle_sessions WHERE vehicle_id = $1",
//       [vehicleId]
//     );
//     attemptsCrrossed = false;

//     console.log("VehicleData>> ", VehicleData.rows[0]);

//     res.json({
//       vehicleId: VehicleData.rows[0].vehicle_id,
//       sessionId: VehicleSessionData.rows[0].session_id,
//       vehicleState: VehicleData.rows[0],
//       vehicleSession: VehicleSessionData.rows[0],
//       attemptsCrrossed,
//     });
//   } catch (err) {
//     console.error(err);
//     res.status(500).json({ error: "Internal server error" });
//   }
// }

// export default verifyOtp;

import db from "../config/db.js";
import { publishVehicleLinked } from "../services/kafka/kafkaProducer.js";
import { registerFMSSocket } from "../sockets/kafka.bridge.js"; // 🔥 Add this

const PACKET_TYPES = {
  VEHICLE_LINKED: "VEHICLE_LINKED",
};

export async function verifyOtp(data, socket, wss) {
  let otp = data.otp;
  let vehicleId = data.vehicleId;
  let attemptsCrossed = false;

  console.log("Verifying OTP:", { otp, vehicleId });

  try {
    // 1️⃣ Check if vehicle exists with this OTP
    const { rows } = await db.query(
      "SELECT * FROM vehicle_sessions WHERE vehicle_id = $1 AND otp = $2",
      [vehicleId, otp]
    );

    console.log("Query result:", rows);

    // 2️⃣ If invalid OTP
    if (rows.length == 0 || rows[0].otp != otp || rows[0].otp == null) {
      try {
        // Increment attempt count
        await db.query(
          "UPDATE vehicle_sessions SET attempt_count = attempt_count + 1 WHERE vehicle_id = $1",
          [vehicleId]
        );

        const { rows: updatedRows } = await db.query(
          "SELECT * FROM vehicle_sessions WHERE vehicle_id = $1",
          [vehicleId]
        );

        // 3️⃣ Check if max attempts reached
        if (updatedRows.length > 0 && updatedRows[0].attempt_count >= 3) {
          await db.query(
            "DELETE FROM vehicle_sessions WHERE vehicle_id = $1 AND is_system_vehicle = false",
            [vehicleId]
          );
          await db.query("DELETE FROM vehicle_state WHERE vehicle_id = $1", [
            vehicleId,
          ]);
          attemptsCrossed = true;

          socket.send(
            JSON.stringify({
              event: "error",
              data: {
                error:
                  "Maximum attempts reached, please link different vehicle",
                attemptsCrossed,
              },
            })
          );
          return;
        }
      } catch (err) {
        console.error("Error updating attempts:", err);
        socket.send(
          JSON.stringify({
            event: "error",
            data: { error: "Internal server error" },
          })
        );
        return;
      }

      socket.send(
        JSON.stringify({
          event: "error",
          data: { error: "Invalid OTP", attemptsCrossed: false },
        })
      );
      return;
    }

    // Valid OTP - fetch vehicle data
    const vehicleDataResult = await db.query(
      "SELECT * FROM vehicle_state WHERE vehicle_id = $1",
      [vehicleId]
    );

    // Update session
    await db.query(
      "UPDATE vehicle_sessions SET attempt_count = 0, is_connection_established = true, last_activity_at = NOW() WHERE vehicle_id = $1",
      [vehicleId]
    );

    const vehicleSessionResult = await db.query(
      "SELECT * FROM vehicle_sessions WHERE vehicle_id = $1",
      [vehicleId]
    );

    const vehicleState = vehicleDataResult.rows[0];
    const vehicleSession = vehicleSessionResult.rows[0];
    const sessionId = vehicleSession.session_id;

    console.log("✅ OTP verified successfully", { vehicleId, sessionId });

    // 🔥 Register this socket (allows multiple portals per vehicle)
    registerFMSSocket(vehicleId, sessionId, socket, {
      vehicleState,
      vehicleSession,
    });

    // Attach metadata to socket
    socket.vehicleId = vehicleId;
    socket.sessionId = sessionId;

    // Send success response to FMS Portal
    socket.send(
      JSON.stringify({
        event: "vehicleLinked",
        data: {
          vehicleId,
          sessionId,
          vehicleState,
          vehicleSession,
          attemptsCrossed: false,
          message: "Vehicle linked successfully",
        },
      })
    );

    // Publish VEHICLE_LINKED to Kafka
    try {
      const packet = {
        type: PACKET_TYPES.VEHICLE_LINKED,
        vehicleId,
        sessionId,
        timestamp: Date.now(),
        vehicleState,
        vehicleSession,
      };

      await publishVehicleLinked(packet);
      console.log("✅ Published VEHICLE_LINKED to Kafka");
    } catch (kafkaError) {
      console.error("❌ Failed to publish VEHICLE_LINKED to Kafka", kafkaError);
    }
  } catch (err) {
    console.error("Error in verifyOtp:", err);
    socket.send(
      JSON.stringify({
        event: "error",
        data: { error: "Internal server error" },
      })
    );
  }
}

export default verifyOtp;
