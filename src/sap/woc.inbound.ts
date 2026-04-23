import type { Job } from 'bullmq';
import type { JobPayload } from '../config/queues';

export interface WOCInboundResult {
  processed: number;
}

// TODO: implement SAP WOC_INBOUND logic
export async function processWocInbound(
  job: Job<JobPayload>
): Promise<WOCInboundResult> {
  const { triggeredBy } = job.data;
  console.log(`[WOC_INBOUND] Processing job#${job.id} (trigger: ${triggeredBy})`);
  // 1. Fetch data from SAP / MySQL
  // 2. Transform / validate
  // 3. batchUpsert to MySQL or push to SAP
  return { processed: 0 };
}
