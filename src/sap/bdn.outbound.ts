import type { Job } from 'bullmq';
import type { JobPayload } from '../config/queues';

export interface BDNOutboundResult {
  processed: number;
}

// TODO: implement SAP BDN_OUTBOUND logic
export async function processBdnOutbound(
  job: Job<JobPayload>
): Promise<BDNOutboundResult> {
  const { triggeredBy } = job.data;
  console.log(`[BDN_OUTBOUND] Processing job#${job.id} (trigger: ${triggeredBy})`);
  // 1. Fetch data from SAP / MySQL
  // 2. Transform / validate
  // 3. batchUpsert to MySQL or push to SAP
  return { processed: 0 };
}
