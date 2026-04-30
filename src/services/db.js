import pg from 'pg';
import dotenv from 'dotenv';

dotenv.config();

const { Pool } = pg;

const pool = new Pool({
    connectionString: process.env.DATABASE_URL || "postgresql://postgres:postgres@localhost:5432/sabahpay",
    max: parseInt(process.env.DB_POOL_MAX || "20"), // Limit max connections
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 2000,
});

export const query = (text, params) => pool.query(text, params);

export default pool;
