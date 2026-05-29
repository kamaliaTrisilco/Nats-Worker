import { decode } from "../utils/codec.js";
import { query } from "../services/db.js";
import redis from "../services/redis.js";

export async function startExpireWorker(nc) {
    const js = nc.jetstream();
    const stream = process.env.STREAM_NAME || "PAYMENT_STREAM";
    const durable = "expire_worker";

    const consumer = await js.consumers.get(stream, durable);
    const messages = await consumer.consume();

    console.log("Expire Worker listening...");

    for await (const msg of messages) {
        const data = decode(msg.data);
        const { transactionId } = data;

        console.log(`\n==== EXPIRE ROLE START [${transactionId}] ====`);

        try {
            // Fetch userId so we can clear cache (event may not include it)
            const txResult = await query(
                `UPDATE transactions SET status = 'EXPIRED', updated_at = NOW()
                 WHERE id = $1 AND status IN ('PENDING', 'PROCESSING')
                 RETURNING user_id`,
                [transactionId]
            );
            console.log(`[${transactionId}] Status → EXPIRED`);

            const userId = txResult.rows[0]?.user_id;
            if (userId) {
                const keys = await redis.keys(`transactions:${userId}:*`);
                if (keys.length > 0) await redis.del(...keys);
            }

            msg.ack();
            console.log(`==== EXPIRE ROLE END [${transactionId}] ====\n`);
        } catch (err) {
            console.error(`[${transactionId}] Error: ${err.message}`);
            msg.nak();
        }
    }
}
