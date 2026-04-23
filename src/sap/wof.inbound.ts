import type { Job } from 'bullmq';
import type { JobPayload } from '../config/queues';

export interface WOFInboundResult {
  processed: number;
}

// TODO: implement SAP WOF_INBOUND logic
export async function processWofInbound(
  job: Job<JobPayload>
): Promise<WOFInboundResult> {
  const { triggeredBy } = job.data;
  console.log(`[WOF_INBOUND] Processing job#${job.id} (trigger: ${triggeredBy})`);
  // 1. Fetch data from SAP / MySQL
  // 2. Transform / validate
  // 3. batchUpsert to MySQL or push to SAP
  return { processed: 0 };
}
