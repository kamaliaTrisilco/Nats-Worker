import dotenv from "dotenv";
import { getNatsConnection, setupJetStream } from "./config/nats.js";
import { startAuthService } from "./roles/auth.js";
import { startPaymentWorker } from "./roles/payment.js";
import { startCallbackWorker } from "./roles/callback.js";
import { startCancelWorker } from "./roles/cancel.js";
import { startExpireWorker } from "./roles/expire.js";
import { startRefundWorker } from "./roles/refund.js";
import { startFailureWorker } from "./roles/failure.js";

dotenv.config();

async function init() {
    const role = process.env.APP_ROLE || "ALL";
    console.log(`Starting Sabah-Pay NATS Worker [Role: ${role}]`);

    const nc = await getNatsConnection();
    if (role.toUpperCase() !== "AUTH") await setupJetStream(nc);

    switch (role.toUpperCase()) {
        case "AUTH":
            await startAuthService(nc);
            break;
        case "PAYMENT":
            await startPaymentWorker(nc);
            break;
        case "CALLBACK":
            await startCallbackWorker(nc);
            break;
        case "CANCEL":
            await startCancelWorker(nc);
            break;
        case "EXPIRE":
            await startExpireWorker(nc);
            break;
        case "FAILURE":
            await startFailureWorker(nc);
            break;
        case "REFUND":
            await startRefundWorker(nc);
            break;
        case "ALL":
            console.log("Running all roles (Development Mode)");
            await Promise.all([
                startAuthService(nc),
                startPaymentWorker(nc),
                startCallbackWorker(nc),
                startCancelWorker(nc),
                startExpireWorker(nc),
                startRefundWorker(nc),
                startFailureWorker(nc)
            ]);
            break;
        default:
            console.error(`Unknown role: ${role}`);
            process.exit(1);
    }
}

// Global error handling
process.on("unhandledRejection", (reason) => {
    console.error("Unhandled Rejection:", reason);
});

init().catch(err => {
    console.error("Failed to initialize:", err);
    process.exit(1);
});
