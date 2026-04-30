import { decode, encode } from "../utils/codec.js";

export async function startExpireWorker(nc) {
    const js = nc.jetstream();
    const stream = process.env.STREAM_NAME || "PAYMENT_STREAM";
    const durable = "expire_worker";
    
    const consumer = await js.consumers.get(stream, durable);
    const messages = await consumer.consume();

    console.log("Expire Worker listening...");

    for await (const msg of messages) {
        try {
            const data = decode(msg.data);
            const txId = data.transactionId;

            console.log(`\n==== EXPIRE ROLE START [${txId}] ====`);
            console.log(`[${txId}] Received Expire Payload:`, JSON.stringify(data, null, 2));

            // 🔐 Auth Validation
            if (data.userToken) {
                const authResponse = await nc.request("auth.v1.validate", encode({ token: data.userToken }), { timeout: 2000 });
                const auth = decode(authResponse.data);
                if (!auth.valid) {
                    console.error(`[${txId}] Expire Auth failed`);
                    msg.term();
                    continue;
                }
            }

            console.log(`Handling expiry for ${txId}`);
            msg.ack();
            console.log(`==== EXPIRE ROLE END [${txId}] ====\n`);
        } catch (err) {
            msg.nak();
        }
    }
}
