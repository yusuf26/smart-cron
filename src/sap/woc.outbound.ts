import type { Job } from 'bullmq';
import type { JobPayload } from '../config/queues';

export interface WOCOutboundResult {
  processed: number;
}

// TODO: implement SAP WOC_OUTBOUND logic
export async function processWocOutbound(
  job: Job<JobPayload>
): Promise<WOCOutboundResult> {
  const { triggeredBy } = job.data;
  console.log(`[WOC_OUTBOUND] Processing job#${job.id} (trigger: ${triggeredBy})`);
  // 1. Fetch data from SAP / MySQL
  // 2. Transform / validate
  // 3. batchUpsert to MySQL or push to SAP
  return { processed: 0 };
}
