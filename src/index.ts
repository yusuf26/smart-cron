import 'dotenv/config';

import { startAllWorkers, closeAllWorkers } from './workers';
import { reloadSchedules, startWatcher, stopAll as stopScheduler } from './scheduler';
import { startApi } from './api';
import { closeAll as closeProducers } from './producers';
import { closePool as closeMysql } from './db/mysql';
import { closeClient as closeRedis } from './config/redis';
import type { FastifyInstance } from 'fastify';

let _app: FastifyInstance | null = null;

async function main(): Promise<void> {
  console.log('[App] Starting smart-cron...');

  // 1. Start BullMQ workers
  startAllWorkers();

  // 2. Load schedules from CouchDB
  await reloadSchedules();

  // 3. Watch CouchDB changes feed — auto-reload on config update
  startWatcher();

  // 4. Start admin API
  _app = await startApi();

  console.log('[App] Ready.');
}

async function shutdown(signal: string): Promise<void> {
  console.log(`\n[App] Received ${signal} — shutting down gracefully...`);
  try {
    stopScheduler();
    if (_app) await _app.close();
    await closeAllWorkers();
    await closeProducers();
    await closeMysql();
    await closeRedis();
    console.log('[App] Shutdown complete.');
    process.exit(0);
  } catch (err) {
    console.error('[App] Shutdown error:', err);
    process.exit(1);
  }
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('uncaughtException', (err) => {
  console.error('[App] Uncaught exception:', err);
  shutdown('uncaughtException');
});

main().catch((err) => {
  console.error('[App] Startup failed:', err);
  process.exit(1);
});
