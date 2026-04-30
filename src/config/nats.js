import { connect, JSONCodec } from "nats";
import dotenv from "dotenv";

dotenv.config();

const jc = JSONCodec();

export async function getNatsConnection() {
    const nc = await connect({
        servers: process.env.NATS_URL || "nats://localhost:4222",
        token: process.env.NATS_TOKEN,
        user: process.env.NATS_USER,
        pass: process.env.NATS_PASS,
    });

    console.log(`Connected to NATS at ${nc.getServer()}`);
    return nc;
}

export async function setupJetStream(nc) {
    const jsm = await nc.jetstreamManager();
    const streamName = process.env.STREAM_NAME || "PAYMENT_STREAM";
    
    // 1. Ensure Stream exists
    const streamConfig = {
        name: streamName,
        subjects: ["payment.>"],
        storage: "file",
        max_msgs: 10000, // Keep last 10k messages
        max_age: 7 * 24 * 60 * 60 * 1000 * 1000 * 1000, // 7 days in nanoseconds
    };

    try {
        await jsm.streams.add(streamConfig);
        console.log(`Stream ${streamName} created.`);
    } catch (err) {
        await jsm.streams.update(streamName, streamConfig);
        console.log(`Stream ${streamName} updated.`);
    }

    // 2. Ensure Consumers are FRESH and FILTERED
    const consumers = [
        { 
            name: "payment_worker", 
            filter: "payment.requested",
            opts: { ack_wait: 30000000000, max_deliver: 5 }
        },
        { name: "callback_worker", filter: "payment.callback.received" },
        { name: "cancel_worker", filter: "payment.cancelled" },
        { name: "expire_worker", filter: "payment.expired" }
    ];

    for (const c of consumers) {
        try {
            // Delete old consumer to force filter update
            try { await jsm.consumers.delete(streamName, c.name); } catch (e) {}
            
            await jsm.consumers.add(streamName, {
                durable_name: c.name,
                ack_policy: "explicit",
                filter_subject: c.filter,
                ...c.opts
            });
        } catch (err) {
            console.error(`Error setting up consumer ${c.name}:`, err.message);
        }
    }

    console.log("Filtered Consumers ensured.");
    return nc.jetstream();
}
