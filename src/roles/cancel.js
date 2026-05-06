import { decode, encode } from "../utils/codec.js";

export async function startCancelWorker(nc) {
    const js = nc.jetstream();
    const stream = process.env.STREAM_NAME || "PAYMENT_STREAM";
    const durable = "cancel_worker";
    
    const consumer = await js.consumers.get(stream, durable);
    const messages = await consumer.consume();

    console.log("Cancel Worker listening...");

    for await (const msg of messages) {
        try {
            const data = decode(msg.data);
            const txId = data.transactionId;

            console.log(`\n==== CANCEL ROLE START [${txId}] ====`);
            console.log(`[${txId}] Received Cancel Payload:`, JSON.stringify(data, null, 2));
            // 🔐 Auth Validation
            if (data.userToken) {
                const authResponse = await nc.request("auth.v1.validate", encode({ token: data.userToken }), { timeout: 2000 });
                const auth = decode(authResponse.data);
                if (!auth.valid) {
                    console.error(`[${txId}] Cancel Auth failed`);
                    msg.term();
                    continue;
                }
            }

            

            console.log(`Handling cancellation for ${txId}`);
            msg.ack();
            console.log(`==== CANCEL ROLE END [${txId}] ====\n`);
        } catch (err) {
            msg.nak();
        }
    }
}
