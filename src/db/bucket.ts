import nano, { DocumentScope, MaybeDocument } from 'nano';
import env from '../config/env';
import type { JobType } from '../config/queues';

// ─── Bucket document shapes ───────────────────────────────────────────────────

export interface BucketRequest extends MaybeDocument {
  type: 'sap-request';
  jobType: JobType;
  jobId: string;
  scheduleName?: string;
  endPoint: string;
  method: string;
  headers?: Record<string, string>;
  body?: unknown;
  timestamp: string;
}

export interface BucketResponse extends MaybeDocument {
  type: 'sap-response';
  jobType: JobType;
  jobId: string;
  scheduleName?: string;
  endPoint: string;
  status: number;
  statusText: string;
  body: unknown;
  durationMs: number;
  timestamp: string;
}

export type BucketEntry = BucketRequest | BucketResponse;

// ─── Client setup ─────────────────────────────────────────────────────────────

let _db: DocumentScope<BucketEntry> | null = null;

function getBucketDb(): DocumentScope<BucketEntry> {
  if (_db) return _db;

  const url = new URL(env.couchdb.url);
  url.username = env.couchdb.user;
  url.password = env.couchdb.password;

  const client = nano(url.toString());
  _db = client.db.use<BucketEntry>(env.couchdb.bucketDb);
  console.log('[Bucket] Connected to:', env.couchdb.bucketDb);
  return _db;
}

// ─── Write helpers ────────────────────────────────────────────────────────────

export async function saveSapRequest(
  data: Omit<BucketRequest, 'type' | 'timestamp'>
): Promise<void> {
  const db = getBucketDb();
  await db.insert({
    ...data,
    type: 'sap-request',
    timestamp: new Date().toISOString(),
  });
}

export async function saveSapResponse(
  data: Omit<BucketResponse, 'type' | 'timestamp'>
): Promise<void> {
  const db = getBucketDb();
  await db.insert({
    ...data,
    type: 'sap-response',
    timestamp: new Date().toISOString(),
  });
}

// ─── Query helpers ────────────────────────────────────────────────────────────

/**
 * Fetch recent bucket entries for a given job type.
 * Requires CouchDB view: _design/bucket / by_jobtype
 *   map: (doc) => emit([doc.jobType, doc.timestamp], null)
 */
export async function getRecentByJobType(
  jobType: JobType,
  limit = 50
): Promise<BucketEntry[]> {
  const db = getBucketDb();
  const result = await db.view<BucketEntry>('bucket', 'by_jobtype', {
    startkey: [jobType, '\uffff'],
    endkey: [jobType, ''],
    descending: true,
    limit,
    include_docs: true,
  });
  return result.rows.map((r) => r.doc as BucketEntry);
}
