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
    const token = jwt.sign({ id: "user_123" }, SECRET);
    const txId = "DUPLICATE_" + Date.now();

    const payload = sc.encode(JSON.stringify({
        transactionId: txId,
        amount: 50.00,
        currency: "MYR",
        userToken: token
    }));

    console.log(`[TEST] Sending first request for ${txId}...`);
    await js.publish("payment.requested", payload);

    console.log(`[TEST] Sending DUPLICATE request for ${txId} immediately...`);
    await js.publish("payment.requested", payload);

    console.log("[TEST] Done. Check worker logs to see the second one being skipped.");
    await nc.close();
}

run().catch(console.error);
