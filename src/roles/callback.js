import { decode } from "../utils/codec.js";
import { query } from "../services/db.js";
import redis from "../services/redis.js";

export async function startCallbackWorker(nc) {
    const js = nc.jetstream();
    const stream = process.env.STREAM_NAME || "PAYMENT_STREAM";
    const durable = "callback_worker";

    const consumer = await js.consumers.get(stream, durable);
    const messages = await consumer.consume();

    console.log("Callback Worker listening...");

    for await (const msg of messages) {
        const data = decode(msg.data);
        const { transactionId, userId, status } = data;

        console.log(`\n==== CALLBACK ROLE START [${transactionId}] ====`);

        try {
            // Update status only if the transaction is still in a pre-final state
            // (guards against the backend's simulateGateway having already written it)
            await query(
                `UPDATE transactions SET status = $1, updated_at = NOW()
                 WHERE id = $2 AND status IN ('PENDING', 'PROCESSING')`,
                [status, transactionId]
            );
            console.log(`[${transactionId}] Status → ${status}`);

            // Clear Redis transaction cache for this user
            if (userId) {
                const keys = await redis.keys(`transactions:${userId}:*`);
                if (keys.length > 0) await redis.del(...keys);
            }

            // Notify merchant webhook (best-effort — failure does not nak the message)
            if (data.merchantId) {
                sendMerchantWebhook(data).catch(err =>
                    console.warn(`[${transactionId}] Webhook failed:`, err.message)
                );
            }

            msg.ack();
            console.log(`==== CALLBACK ROLE END [${transactionId}] ====\n`);
        } catch (err) {
            console.error(`[${transactionId}] Error: ${err.message}`);
            msg.nak();
        }
    }
}

async function sendMerchantWebhook({ transactionId, merchantId, status, amount, currency }) {
    const result = await query(
        `SELECT webhook_url, allow_callback FROM merchants WHERE id::text = $1 OR code = $1`,
        [String(merchantId)]
    );
    const merchant = result.rows[0];
    if (!merchant?.allow_callback || !merchant?.webhook_url) return;

    const payload = { transactionId, status, amount, currency, timestamp: new Date().toISOString() };
    const response = await fetch(merchant.webhook_url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(5000),
    });
    console.log(`[${transactionId}] Webhook → ${merchant.webhook_url} → HTTP ${response.status}`);
}
