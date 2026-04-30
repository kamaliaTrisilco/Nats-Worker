import { connect } from "nats";
import jwt from "jsonwebtoken";
import dotenv from "dotenv";
import { sc } from "../src/utils/codec.js";

dotenv.config();

async function run() {
    const nc = await connect({
        servers: process.env.NATS_URL || "nats://localhost:4222",
        token: process.env.NATS_TOKEN
    });
    const js = nc.jetstream();

    const SECRET = process.env.JWT_SECRET || "your-tech-secret-change-me";
    const token = jwt.sign({ id: "super_user_123" }, SECRET);
    const txId = "TX_FLOW_" + Date.now();

    // 1. Publish Payment Request
    console.log(`[FLOW] 1. Requesting payment for ${txId}...`);
    await js.publish("payment.requested", sc.encode(JSON.stringify({
        transactionId: txId,
        amount: 350.00,
        currency: "MYR",
        userToken: token
    })));

    // 2. Wait for simulation
    console.log("[FLOW] 2. Waiting 3 seconds (Simulating timeout)...");
    await new Promise(resolve => setTimeout(resolve, 3000));

    // 3. Publish Expiry
    console.log(`[FLOW] 3. Triggering EXPIRY for ${txId}...`);
    await js.publish("payment.expired", sc.encode(JSON.stringify({
        transactionId: txId,
        reason: "User did not complete payment in time",
        userToken: token
    })));

    console.log("[FLOW] Test sequence completed!");
    await nc.close();
}

run().catch(console.error);
