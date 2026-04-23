import type { Job } from 'bullmq';
import type { JobPayload } from '../config/queues';

export interface WOFOutboundResult {
  processed: number;
}

// TODO: implement SAP WOF_OUTBOUND logic
export async function processWofOutbound(
  job: Job<JobPayload>
): Promise<WOFOutboundResult> {
  const { triggeredBy } = job.data;
  console.log(`[WOF_OUTBOUND] Processing job#${job.id} (trigger: ${triggeredBy})`);
  // 1. Fetch data from SAP / MySQL
  // 2. Transform / validate
  // 3. batchUpsert to MySQL or push to SAP
  return { processed: 0 };
}
