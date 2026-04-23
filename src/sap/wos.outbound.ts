import type { Job } from 'bullmq';
import type { JobPayload } from '../config/queues';

export interface WOSOutboundResult {
  processed: number;
}

// TODO: implement SAP WOS_OUTBOUND logic
export async function processWosOutbound(
  job: Job<JobPayload>
): Promise<WOSOutboundResult> {
  const { triggeredBy } = job.data;
  console.log(`[WOS_OUTBOUND] Processing job#${job.id} (trigger: ${triggeredBy})`);
  // 1. Fetch data from SAP / MySQL
  // 2. Transform / validate
  // 3. batchUpsert to MySQL or push to SAP
  return { processed: 0 };
}
