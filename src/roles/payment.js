import { decode, encode } from "../utils/codec.js";
import { acquireLock, releaseLock } from "../services/redis.js";
import { query } from "../services/db.js";

export async function startPaymentWorker(nc) {
    const js = nc.jetstream();
    const stream = process.env.STREAM_NAME || "PAYMENT_STREAM";
    const durable = process.env.DURABLE_NAME || "payment_worker";
    const dlqSubject = process.env.DLQ_SUBJECT || "payment.failed.dlq";

    console.log(`Connecting to consumer: ${durable} on stream: ${stream}`);

    // Use the New JetStream API
    const consumer = await js.consumers.get(stream, durable);
    const messages = await consumer.consume();

    console.log(`Payment Worker listening [Durable: ${durable}]...`);

    for await (const msg of messages) {
        try {
            const data = decode(msg.data);
            const txId = data.transactionId;

            console.log(`\n==== PAYMENT ROLE START [${txId}] ====`);
            console.log(`[${txId}] Received Payload:`, JSON.stringify(data, null, 2));
            console.log(`[${txId}] Processing request...`);

            // 1. Auth Validation Check
            if (data.userToken) {
                const authResponse = await nc.request(
                    "auth.v1.validate",
                    encode({ token: data.userToken }),
                    { timeout: 2000 }
                );

                const auth = decode(authResponse.data);
                if (!auth.valid) {
                    console.error(`[${txId}] Auth failed: ${auth.error}`);
                    msg.term();
                    continue;
                }
                console.log(`[${txId}] Auth success for user: ${auth.user.id}`);
            }

            // 2. Idempotency Lock
            const locked = await acquireLock(`payment:${txId}`);
            if (!locked) {
                console.warn(`[${txId}] Already being processed. Skipping.`);
                msg.ack();
                continue;
            }

            // 3. Core Logic
            console.log(`[${txId}] Executing payment logic...`);

            // --- TEST ONLY: Throw error if amount is -1 for retry testing ---
            // if (data.amount === -1) {
            //     throw new Error("Simulated Processing Failure");
            // }
            // -------------------------------------------------------------

            // // Update Database (Example)
            // await query(
            //     "INSERT INTO payments (transaction_id, status, amount, currency, created_at) VALUES ($1, $2, $3, $4, NOW()) ON CONFLICT (transaction_id) DO UPDATE SET status = $2",
            //     [txId, "PROCESSING", data.amount, data.currency]
            // );

            // // Success!
            // await query("UPDATE payments SET status = $1 WHERE transaction_id = $2", ["COMPLETED", txId]);

            msg.ack();
            console.log(`[${txId}] Completed successfully.`);
            console.log(`==== PAYMENT ROLE END [${txId}] ====\n`);

        } catch (err) {
            const data = decode(msg.data);
            const txId = data.transactionId;
            console.error(`[${txId}] Error: ${err.message}`);

            // 🔓 Release the lock so the retry can proceed!
            await releaseLock(`payment:${txId}`);

            const deliveryCount = msg.info?.redeliveryCount || 0;
            if (deliveryCount >= 4) {
                console.error(`[${txId}] Max retries reached (5 of 5). Moving to DLQ: ${dlqSubject}`);
                await nc.publish(dlqSubject, msg.data);
                msg.ack();
                console.log(`==== PAYMENT ROLE END [${txId}] ====\n`);
            } else {
                console.log(`[${txId}] Retrying in 3 seconds... (Attempt ${deliveryCount + 1} of 5)`);
                // Wait 3 seconds before sending it back to NATS
                setTimeout(() => msg.nak(), 3000);
                console.log(`==== PAYMENT ROLE END [${txId}] ====\n`);
            }
        }
    }
}
