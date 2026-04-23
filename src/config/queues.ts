import type { JobsOptions } from 'bullmq';
import type { InterfaceConfig } from '../db/couchdb';

export const JOB_TYPES = [
  'BDN_INBOUND',
  'BDN_OUTBOUND',
  'WOC_INBOUND',
  'WOC_OUTBOUND',
  'WOF_INBOUND',
  'WOF_OUTBOUND',
  'WOS_INBOUND',
  'WOS_OUTBOUND',
] as const;

export type JobType = (typeof JOB_TYPES)[number];

/** Maps CouchDB interface code → JobType */
export const CODE_TO_JOB_TYPE: Record<string, JobType> = {
  'bdn-in': 'BDN_INBOUND',
  'bdn-out': 'BDN_OUTBOUND',
  'woc-in': 'WOC_INBOUND',
  'woc-out': 'WOC_OUTBOUND',
  'wof-in': 'WOF_INBOUND',
  'wof-out': 'WOF_OUTBOUND',
  'wos-in': 'WOS_INBOUND',
  'wos-out': 'WOS_OUTBOUND',
};

export const QUEUE_NAMES: Record<JobType, string> = Object.fromEntries(
  JOB_TYPES.map((type) => [type, `q:${type.toLowerCase().replace('_', ':')}`])
) as Record<JobType, string>;

export const DEFAULT_JOB_OPTIONS: JobsOptions = {
  attempts: 3,
  backoff: { type: 'exponential', delay: 5000 },
  removeOnComplete: { count: 500 },
  removeOnFail: { count: 1000 },
};

export interface JobPayload {
  triggeredBy: 'scheduler' | 'manual-api';
  scheduleName?: string;
  interfaceConfig?: InterfaceConfig; // present for scheduler-triggered jobs
  [key: string]: unknown;
}
