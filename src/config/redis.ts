import IORedis from 'ioredis';
import env from './env';

let _client: IORedis | null = null;

const redisOptions = {
  host: env.redis.host,
  port: env.redis.port,
  password: env.redis.password,
  db: env.redis.db,
  maxRetriesPerRequest: null, // required by BullMQ
  enableReadyCheck: false,
} as const;

/**
 * Shared ioredis client for general use (non-BullMQ).
 */
export function getClient(): IORedis {
  if (_client) return _client;

  _client = new IORedis(redisOptions);
  _client.on('connect', () => console.log('[Redis] Connected'));
  _client.on('error', (err: Error) => console.error('[Redis] Error:', err.message));

  return _client;
}

/**
 * Fresh dedicated connection — required per BullMQ Queue / Worker / QueueEvents.
 */
export function newConnection(): IORedis {
  return new IORedis(redisOptions);
}

export async function closeClient(): Promise<void> {
  if (_client) {
    await _client.quit();
    _client = null;
  }
}
