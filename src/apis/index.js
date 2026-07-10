import express from "express";
import { getAllVehicles } from "./getAllVehicles.js";

import verifyOtp from "./verifyOtp.js";

const router = express.Router();

router.get("/getAllVehicles", getAllVehicles);
router.post("/verifyOtp", verifyOtp);
// router.post("/linkVehicle", verifyOtp);

export default router;
