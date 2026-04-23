import { Worker } from 'bullmq';
import { createWorker } from './baseWorker';
import { JobPayload } from '../config/queues';

import { processBdnInbound } from '../sap/bdn.inbound';
import { processBdnOutbound } from '../sap/bdn.outbound';
import { processWocInbound } from '../sap/woc.inbound';
import { processWocOutbound } from '../sap/woc.outbound';
import { processWofInbound } from '../sap/wof.inbound';
import { processWofOutbound } from '../sap/wof.outbound';
import { processWosInbound } from '../sap/wos.inbound';
import { processWosOutbound } from '../sap/wos.outbound';

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const _workers: Worker<JobPayload, any>[] = [];

export function startAllWorkers(): void {
  _workers.push(
    createWorker('BDN_INBOUND', processBdnInbound),
    createWorker('BDN_OUTBOUND', processBdnOutbound),
    createWorker('WOC_INBOUND', processWocInbound),
    createWorker('WOC_OUTBOUND', processWocOutbound),
    createWorker('WOF_INBOUND', processWofInbound),
    createWorker('WOF_OUTBOUND', processWofOutbound),
    createWorker('WOS_INBOUND', processWosInbound),
    createWorker('WOS_OUTBOUND', processWosOutbound),
  );

  console.log(`[Workers] ${_workers.length} workers started`);
}

export async function closeAllWorkers(): Promise<void> {
  await Promise.all(_workers.map((w) => w.close()));
  _workers.length = 0;
}
