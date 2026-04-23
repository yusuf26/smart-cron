import type { Job } from 'bullmq';
import type { JobPayload } from '../config/queues';

export interface WOSInboundResult {
  processed: number;
}

// TODO: implement SAP WOS_INBOUND logic
export async function processWosInbound(
  job: Job<JobPayload>
): Promise<WOSInboundResult> {
  const { triggeredBy } = job.data;
  console.log(`[WOS_INBOUND] Processing job#${job.id} (trigger: ${triggeredBy})`);
  // 1. Fetch data from SAP / MySQL
  // 2. Transform / validate
  // 3. batchUpsert to MySQL or push to SAP
  return { processed: 0 };
}
