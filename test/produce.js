import { connect } from "nats";
import jwt from "jsonwebtoken";
import dotenv from "dotenv";
import { sc } from "../src/utils/codec.js";

dotenv.config();

const type = process.argv[2] || "payment"; // Get type from command line

async function run() {
    const nc = await connect({
        servers: process.env.NATS_URL || "nats://localhost:4222",
        token: process.env.NATS_TOKEN
    });
    const js = nc.jetstream();

    const SECRET = process.env.JWT_SECRET || "your-tech-secret-change-me";
    const token = jwt.sign({ id: "user_123", name: "John Doe" }, SECRET);

    const txId = "TX_" + Date.now();
    let subject = "";
    let payload = { test_data: "Test Info", transactionId: txId, userToken: token }; // Token included by default

    switch (type.toLowerCase()) {
        case "callback":
            subject = "payment.callback.received";
            break;
        case "cancel":
            subject = "payment.cancelled";
            break;
        case "expire":
            subject = "payment.expired";
            break;
        default:
            subject = "payment.requested";
            payload = { ...payload, amount: 100.50, currency: "MYR", userToken: token };
    }

    console.log(`Publishing to [${subject}] for ${txId}...`);

    await js.publish(subject, sc.encode(JSON.stringify(payload)));

    console.log("Message published successfully!");
    await nc.close();
}

run().catch(console.error);
