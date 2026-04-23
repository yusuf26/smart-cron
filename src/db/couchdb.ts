import nano, { DocumentScope, MaybeDocument } from 'nano';
import env from '../config/env';

// ─── Document shapes from CouchDB ────────────────────────────────────────────

export interface InterfaceCredentials {
  username: string;
  password: string;
}

export interface InterfaceSchedule {
  name: string;
  UoMInterval: 'minute' | 'hour';
  interval: string;
  start: string; // "HH:MM"
  end: string;   // "HH:MM"
}

export interface InterfaceConfig {
  code: string;
  name: string;
  domain: string;
  endPoint: string;
  credentials: InterfaceCredentials;
  method: string;
  schedules: InterfaceSchedule[];
}

export interface CronConfigDoc extends MaybeDocument {
  type: 'cronjob-interface';
  topic: string;
  data: InterfaceConfig[];
}

// ─── Execution log ────────────────────────────────────────────────────────────

export interface ExecutionLog extends MaybeDocument {
  jobType: string;
  jobId: string;
  status: 'success' | 'error';
  durationMs: number;
  payload: unknown;
  result?: unknown;
  error?: string;
  timestamp?: string;
  type?: string;
}

// ─── Client setup ─────────────────────────────────────────────────────────────

let _nano: ReturnType<typeof nano> | null = null;
let _configDb: DocumentScope<CronConfigDoc> | null = null;
let _logDb: DocumentScope<ExecutionLog> | null = null;

function getNano(): ReturnType<typeof nano> {
  if (_nano) return _nano;
  const url = new URL(env.couchdb.url);
  url.username = env.couchdb.user;
  url.password = env.couchdb.password;
  _nano = nano(url.toString());
  console.log('[CouchDB] Client initialized:', env.couchdb.url);
  return _nano;
}

/**
 * Return a typed DocumentScope for any CouchDB database on the shared server.
 * Reuses the singleton nano client.
 */
export function useDb<T extends MaybeDocument>(dbName: string): DocumentScope<T> {
  return getNano().db.use<T>(dbName);
}

export function getConfigDb(): DocumentScope<CronConfigDoc> {
  if (_configDb) return _configDb;
  _configDb = getNano().db.use<CronConfigDoc>(env.couchdb.configDb);
  return _configDb;
}

export function getLogDb(): DocumentScope<ExecutionLog> {
  if (_logDb) return _logDb;
  _logDb = getNano().db.use<ExecutionLog>(env.couchdb.logDb);
  return _logDb;
}

// ─── Config loader ────────────────────────────────────────────────────────────

/**
 * Fetch the single config document and return the interface array.
 */
export async function loadCronConfigs(): Promise<InterfaceConfig[]> {
  const db = getConfigDb();
  const doc = await db.get(env.couchdb.configDocId);
  return doc.data;
}

// ─── Changes feed watcher ────────────────────────────────────────────────────

/**
 * Long-poll the CouchDB _changes feed for the config document.
 * Calls `onChange` whenever the document is updated.
 * Returns a stop function.
 */
export function startChangesWatcher(onChange: () => Promise<void>): () => void {
  let running = true;
  let since: string | number = 'now';
  const docId = env.couchdb.configDocId;
  const db = getConfigDb();

  const poll = async (): Promise<void> => {
    while (running) {
      try {
        // longpoll blocks up to 30s on the CouchDB side
        const result = await (db as any).changes({
          since,
          feed: 'longpoll',
          timeout: 30_000,
          filter: '_doc_ids',
          doc_ids: JSON.stringify([docId]),
        });

        since = result.last_seq;

        if (result.results?.length > 0) {
          console.log('[CouchDB Watcher] Config changed — reloading schedules...');
          await onChange().catch((err: Error) =>
            console.error('[CouchDB Watcher] Reload error:', err.message)
          );
        }
      } catch (err) {
        if (!running) break;
        console.error('[CouchDB Watcher] Poll error:', (err as Error).message);
        await sleep(5_000);
      }
    }
  };

  poll(); // fire-and-forget
  console.log('[CouchDB Watcher] Watching doc:', docId);

  return () => {
    running = false;
    console.log('[CouchDB Watcher] Stopped');
  };
}

// ─── Execution log writer ─────────────────────────────────────────────────────

export async function writeLog(entry: Omit<ExecutionLog, 'timestamp' | 'type'>): Promise<void> {
  const db = getLogDb();
  await db.insert({
    ...entry,
    timestamp: new Date().toISOString(),
    type: 'execution_log',
  });
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}
