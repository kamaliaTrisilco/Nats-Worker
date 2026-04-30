import { connect } from "nats";
import dotenv from "dotenv";

dotenv.config();

async function run() {
    const nc = await connect({ 
        servers: process.env.NATS_URL || "nats://localhost:4222",
        token: process.env.NATS_TOKEN
    });
    const jsm = await nc.jetstreamManager();
    const stream = process.env.STREAM_NAME || "PAYMENT_STREAM";

    console.log(`\n--- NATS STREAM STATS: ${stream} ---`);
    const si = await jsm.streams.info(stream);
    console.log(`Total Messages in Stream: ${si.state.messages}`);

    const consumers = await jsm.consumers.list(stream).next();
    for (const c of consumers) {
        console.log(`\nConsumer: ${c.name}`);
        console.log(` - Pending in Queue: ${c.num_pending}`);
        console.log(` - Currently Working: ${c.num_ack_pending}`);
        console.log(` - Total Redelivered: ${c.num_redelivered}`);
    }

    await nc.close();
}

run().catch(console.error);
