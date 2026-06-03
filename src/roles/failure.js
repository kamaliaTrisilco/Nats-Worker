import { decode } from "../utils/codec.js";
import { query } from "../services/db.js";
import redis from "../services/redis.js";

export async function startFailureWorker(nc) {
    const js = nc.jetstream();
    const stream = process.env.STREAM_NAME || "PAYMENT_STREAM";
    const durable = "failure_worker";

    const consumer = await js.consumers.get(stream, durable);
    const messages = await consumer.consume();

    console.log("Failure Worker listening...");

    for await (const msg of messages) {
        const data = decode(msg.data);
        const { transactionId, userId } = data;

        console.log(`\n==== FAILURE ROLE START [${transactionId}] ====`);

        try {
            await query(
                `UPDATE transactions SET status = 'FAILED', updated_at = NOW()
                 WHERE id = $1 AND status IN ('PENDING', 'PROCESSING')`,
                [transactionId]
            );
            console.log(`[${transactionId}] Status → FAILED`);

            if (userId) {
                const keys = await redis.keys(`transactions:${userId}:*`);
                if (keys.length > 0) await redis.del(...keys);
            }

            msg.ack();
            console.log(`==== FAILURE ROLE END [${transactionId}] ====\n`);
        } catch (err) {
            console.error(`[${transactionId}] Error: ${err.message}`);
            msg.nak();
        }
    }
}
