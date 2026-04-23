import mysql, { Pool, RowDataPacket, ResultSetHeader, ExecuteValues } from 'mysql2/promise';
import env from '../config/env';

let _pool: Pool | null = null;

export function getPool(): Pool {
  if (_pool) return _pool;

  _pool = mysql.createPool({
    host: env.mysql.host,
    port: env.mysql.port,
    user: env.mysql.user,
    password: env.mysql.password,
    database: env.mysql.database,
    waitForConnections: true,
    connectionLimit: env.mysql.poolMax,
    queueLimit: 0,
    enableKeepAlive: true,
    keepAliveInitialDelay: 10_000,
  });

  console.log('[MySQL] Pool created (max:', env.mysql.poolMax, ')');
  return _pool;
}

interface QueryOptions {
  retries?: number;
  retryDelay?: number;
}

/**
 * Execute a query with automatic deadlock retry (ER_LOCK_DEADLOCK = 1213).
 */
export async function query<T extends RowDataPacket[] | ResultSetHeader>(
  sql: string,
  params: ExecuteValues = [],
  { retries = 3, retryDelay = 200 }: QueryOptions = {}
): Promise<T> {
  const pool = getPool();
  let attempt = 0;

  while (true) {
    try {
      const [rows] = await pool.execute<T>(sql, params);
      return rows;
    } catch (err) {
      const mysqlErr = err as { errno?: number; message: string };
      if (mysqlErr.errno === 1213 && attempt < retries) {
        attempt++;
        console.warn(`[MySQL] Deadlock detected — retry ${attempt}/${retries}`);
        await sleep(retryDelay * attempt);
        continue;
      }
      throw err;
    }
  }
}

/**
 * Batch upsert — single INSERT ... ON DUPLICATE KEY UPDATE.
 * Handles thousands of rows in one round-trip.
 */
export async function batchUpsert(
  table: string,
  columns: string[],
  rows: unknown[][],
  updateCols?: string[]
): Promise<ResultSetHeader> {
  if (!rows.length) return {} as ResultSetHeader;

  const placeholders = rows.map(() => `(${columns.map(() => '?').join(',')})`).join(',');
  const flatValues: ExecuteValues = rows.flat() as ExecuteValues;
  const targets = updateCols ?? columns;
  const updates = targets.map((c) => `\`${c}\` = VALUES(\`${c}\`)`).join(', ');

  const sql = `
    INSERT INTO \`${table}\` (${columns.map((c) => `\`${c}\``).join(',')})
    VALUES ${placeholders}
    ON DUPLICATE KEY UPDATE ${updates}
  `;

  return query<ResultSetHeader>(sql, flatValues);
}

export async function closePool(): Promise<void> {
  if (_pool) {
    await _pool.end();
    _pool = null;
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}
