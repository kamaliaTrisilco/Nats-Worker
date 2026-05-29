import Redis from "ioredis";

const redis = new Redis(process.env.REDIS_URL || "redis://localhost:6379", {
    password: process.env.REDIS_PASSWORD || undefined,
});

const LOCK_TTL = parseInt(process.env.REDIS_LOCK_TTL_SEC || "30");

export async function acquireLock(key) {
    const fullKey = `lock:${key}`;
    const result = await redis.set(fullKey, "1", "NX", "EX", LOCK_TTL);
    return result === "OK";
}

export async function releaseLock(key) {
    const fullKey = `lock:${key}`;
    await redis.del(fullKey);
}

export default redis;
