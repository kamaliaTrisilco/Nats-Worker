import { decode } from "../utils/codec.js";
import { acquireLock, releaseLock } from "../services/redis.js";
import { query } from "../services/db.js";

export async function startPaymentWorker(nc) {
    const js = nc.jetstream();
    const stream = process.env.STREAM_NAME || "PAYMENT_STREAM";
    const durable = process.env.DURABLE_NAME || "payment_worker";
    const dlqSubject = process.env.DLQ_SUBJECT || "payment.failed.dlq";

    const consumer = await js.consumers.get(stream, durable);
    const messages = await consumer.consume();

    console.log(`Payment Worker listening [Durable: ${durable}]...`);

    for await (const msg of messages) {
        let txId;
        try {
            const data = decode(msg.data);
            txId = data.transactionId;

            console.log(`\n==== PAYMENT ROLE START [${txId}] ====`);

            const locked = await acquireLock(`payment:${txId}`);
            if (!locked) {
                console.warn(`[${txId}] Already being processed. Skipping.`);
                msg.ack();
                continue;
            }

            // Mark as PROCESSING (only if still PENDING — guard against simulateGateway race)
            const result = await query(
                `UPDATE transactions SET status = 'PROCESSING', updated_at = NOW()
                 WHERE id = $1 AND status = 'PENDING'
                 RETURNING id`,
                [txId]
            );

            if (result.rowCount === 0) {
                console.warn(`[${txId}] Not in PENDING state — already handled downstream.`);
            } else {
                console.log(`[${txId}] Status → PROCESSING`);
            }

            msg.ack();
            console.log(`==== PAYMENT ROLE END [${txId}] ====\n`);

        } catch (err) {
            console.error(`[${txId}] Error: ${err.message}`);
            if (txId) await releaseLock(`payment:${txId}`);

            const deliveryCount = msg.info?.redeliveryCount || 0;
            if (deliveryCount >= 4) {
                console.error(`[${txId}] Max retries reached. Moving to DLQ: ${dlqSubject}`);
                await nc.publish(dlqSubject, msg.data);
                msg.ack();
            } else {
                console.log(`[${txId}] Retrying... (attempt ${deliveryCount + 1} of 5)`);
                setTimeout(() => msg.nak(), 3000);
            }
            console.log(`==== PAYMENT ROLE END [${txId}] ====\n`);
        }
    }
}
