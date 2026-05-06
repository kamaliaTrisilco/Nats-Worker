import { decode, encode } from "../utils/codec.js";

export async function startCallbackWorker(nc) {
    const js = nc.jetstream();
    const stream = process.env.STREAM_NAME || "PAYMENT_STREAM";
    const durable = "callback_worker";
    
    const consumer = await js.consumers.get(stream, durable);
    const messages = await consumer.consume();

    console.log("Callback Worker listening...");

    for await (const msg of messages) {
        try {
            const data = decode(msg.data);
            const txId = data.transactionId;

            console.log(`\n==== CALLBACK ROLE START [${txId}] ====`);
            console.log(`[${txId}] Received Callback Payload:`, JSON.stringify(data, null, 2));

            // 🔐 Auth Validation
            if (data.userToken) {
                const authResponse = await nc.request("auth.v1.validate", encode({ token: data.userToken }), { timeout: 2000 });
                const auth = decode(authResponse.data);
                if (!auth.valid) {
                    console.error(`[${txId}] Callback Auth failed`);
                    msg.term();
                    continue;
                }
            }


            

            console.log(`Processing callback for ${txId}`);
            msg.ack();
            console.log(`==== CALLBACK ROLE END [${txId}] ====\n`);
        } catch (err) {
            console.error("Callback error:", err.message);
            msg.nak();
        }
    }
}
