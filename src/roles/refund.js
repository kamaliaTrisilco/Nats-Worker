import { decode } from "../utils/codec.js";
import { query } from "../services/db.js";
import redis from "../services/redis.js";

export async function startRefundWorker(nc) {
    const js = nc.jetstream();
    const stream = process.env.STREAM_NAME || "PAYMENT_STREAM";
    const durable = "refund_worker";

    const consumer = await js.consumers.get(stream, durable);
    const messages = await consumer.consume();

    console.log("Refund Worker listening...");

    for await (const msg of messages) {
        const data = decode(msg.data);
        const { refundId, transactionId, amount, userId, merchantId, currency } = data;

        console.log(`\n==== REFUND ROLE START [${refundId || transactionId}] ====`);

        try {
            // Process the refund — in production this calls the payment gateway refund API.
            // For now we simulate success immediately.
            await processRefundGateway({ refundId, transactionId, amount, currency });

            let finalRefundId = refundId;
            if (!finalRefundId) {
                // Check if a refund already exists for this transaction
                const checkRefund = await query(
                    `SELECT id FROM refunds WHERE transaction_id = $1`,
                    [transactionId]
                );
                if (checkRefund.rowCount > 0) {
                    finalRefundId = checkRefund.rows[0].id;
                } else {
                    const insertRes = await query(
                        `INSERT INTO refunds (transaction_id, requested_by, amount, reason, status, processed_at)
                         VALUES ($1, $2, $3, $4, 'PROCESSED', NOW())
                         RETURNING id`,
                        [transactionId, userId || null, amount, data.reason || 'Direct Refund']
                    );
                    finalRefundId = insertRes.rows[0].id;
                }
            } else {
                // Mark refund as PROCESSED
                await query(
                    `UPDATE refunds
                     SET status = 'PROCESSED', processed_at = NOW(), updated_at = NOW()
                     WHERE id = $1 AND status = 'APPROVED'`,
                    [finalRefundId]
                );
            }

            // Append audit event: Refund Successful
            await query(
                `INSERT INTO refund_events (refund_id, event_text)
                 VALUES ($1, $2)`,
                [finalRefundId, `Order No:${transactionId}, Refund Successful, RM${Number(amount).toFixed(2)}`]
            );

            // Mark the original transaction as REFUNDED
            await query(
                `UPDATE transactions SET status = 'REFUNDED', updated_at = NOW()
                 WHERE id = $1 AND status IN ('REFUND_PENDING', 'SUCCESS')`,
                [transactionId]
            );
            console.log(`[${finalRefundId}] Transaction ${transactionId} → REFUNDED`);

            // Clear Redis cache for this user
            if (userId) {
                const keys = await redis.keys(`transactions:${userId}:*`);
                if (keys.length > 0) await redis.del(...keys);
            }

            // Notify merchant webhook (best-effort)
            if (merchantId) {
                sendRefundWebhook({ refundId: finalRefundId, transactionId, amount, currency, merchantId })
                    .catch(err => console.warn(`[${finalRefundId}] Refund webhook failed:`, err.message));
            }

            msg.ack();
            console.log(`[${finalRefundId}] Refund processed successfully.`);
            console.log(`==== REFUND ROLE END [${finalRefundId}] ====\n`);

        } catch (err) {
            console.error(`[${refundId || transactionId}] Error: ${err.message}`);
            msg.nak();
        }
    }
}

// Stub: replace with real gateway refund API call in production
async function processRefundGateway({ refundId, transactionId, amount, currency }) {
    console.log(`[${refundId}] Simulating gateway refund: ${currency} ${amount} for tx ${transactionId}`);
    await new Promise(r => setTimeout(r, 200)); // simulate network delay
}

async function sendRefundWebhook({ refundId, transactionId, amount, currency, merchantId }) {
    const result = await query(
        `SELECT webhook_url, allow_callback FROM merchants WHERE id::text = $1 OR code = $1`,
        [String(merchantId)]
    );
    const merchant = result.rows[0];
    if (!merchant?.allow_callback || !merchant?.webhook_url) return;

    const payload = {
        event: "refund.processed",
        refundId,
        transactionId,
        amount,
        currency,
        timestamp: new Date().toISOString(),
    };
    const response = await fetch(merchant.webhook_url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(5000),
    });
    console.log(`[${refundId}] Refund webhook → ${merchant.webhook_url} → HTTP ${response.status}`);
}
