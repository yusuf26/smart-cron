import { Worker, Job } from 'bullmq';
import { newConnection } from '../config/redis';
import { QUEUE_NAMES, JobType, JobPayload } from '../config/queues';
import { writeLog } from '../db/couchdb';
import env from '../config/env';

export type Processor<TResult = unknown> = (job: Job<JobPayload>) => Promise<TResult>;

export interface WorkerOptions {
  concurrency?: number;
}

/**
 * Factory to create a typed BullMQ worker with structured logging.
 */
export function createWorker<TResult = unknown>(
  jobType: JobType,
  processor: Processor<TResult>,
  opts: WorkerOptions = {}
): Worker<JobPayload, TResult> {
  const concurrency = opts.concurrency ?? env.bullmq.defaultConcurrency;

  const worker = new Worker<JobPayload, TResult>(
    QUEUE_NAMES[jobType],
    async (job) => {
      const start = Date.now();
      console.log(`[${jobType}] Processing job#${job.id}`);

      try {
        const result = await processor(job);

        writeLog({
          jobType,
          jobId: job.id ?? '',
          status: 'success',
          durationMs: Date.now() - start,
          payload: job.data,
          result,
        }).catch((e: Error) => console.warn(`[${jobType}] Log write failed:`, e.message));

        return result;
      } catch (err) {
        const error = err as Error;

        writeLog({
          jobType,
          jobId: job.id ?? '',
          status: 'error',
          durationMs: Date.now() - start,
          payload: job.data,
          error: error.message,
        }).catch((e: Error) => console.warn(`[${jobType}] Log write failed:`, e.message));

        throw err;
      }
    },
    {
      connection: newConnection(),
      prefix: env.bullmq.prefix,
      concurrency,
    }
  );

  worker.on('completed', (job) => console.log(`[${jobType}] job#${job.id} completed`));
  worker.on('failed', (job, err) =>
    console.error(`[${jobType}] job#${job?.id} failed:`, err.message)
  );
  worker.on('error', (err) => console.error(`[${jobType}] Worker error:`, err.message));

  console.log(`[Worker] ${jobType} started (concurrency: ${concurrency})`);
  return worker;
}
