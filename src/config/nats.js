import { connect } from "nats";
import dotenv from "dotenv";

dotenv.config();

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

    const streamConfig = {
        name: streamName,
        subjects: ["payment.>"],
        storage: "file",
        max_msgs: 10000,
        max_age: 7 * 24 * 60 * 60 * 1000 * 1000 * 1000, // 7 days in nanoseconds
    };

    try {
        await jsm.streams.add(streamConfig);
        console.log(`Stream ${streamName} created.`);
    } catch (err) {
        await jsm.streams.update(streamName, streamConfig);
        console.log(`Stream ${streamName} already exists, config updated.`);
    }

    const consumers = [
        {
            name: "payment_worker",
            filter: "payment.requested",
            opts: { ack_wait: 30_000_000_000, max_deliver: 5 }
        },
        { name: "callback_worker", filter: "payment.callback.received" },
        { name: "cancel_worker",   filter: "payment.cancelled" },
        { name: "expire_worker",   filter: "payment.expired" },
        { name: "failure_worker",  filter: "payment.failed" },
        { name: "refund_worker",   filter: "payment.refunded" }
    ];

    for (const c of consumers) {
        const config = {
            durable_name: c.name,
            ack_policy: "explicit",
            filter_subject: c.filter,
            ...c.opts
        };
        try {
            await jsm.consumers.info(streamName, c.name);
            console.log(`Consumer ${c.name} already exists.`);
        } catch (_notFound) {
            try {
                await jsm.consumers.add(streamName, config);
                console.log(`Consumer ${c.name} created.`);
            } catch (err) {
                console.error(`Error creating consumer ${c.name}:`, err.message);
            }
        }
    }

    console.log("JetStream consumers ready.");
    return nc.jetstream();
}
