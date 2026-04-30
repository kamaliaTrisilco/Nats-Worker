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
    const token = jwt.sign({ id: "retry_user_123" }, SECRET);
    const txId = "RETRY_TEST_" + Date.now();

    console.log(`[TEST] Sending failing request for ${txId} (Amount: -1)...`);

    // We send amount: -1 to trigger the "Simulated Processing Failure" in the worker
    await js.publish("payment.requested", sc.encode(JSON.stringify({
        transactionId: txId,
        amount: -1,
        currency: "MYR",
        userToken: token
    })));

    console.log("[TEST] Done. Watch the worker logs to see 5 retries and then DLQ move.");
    await nc.close();
}

run().catch(console.error);
