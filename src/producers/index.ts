import { Queue, Job } from 'bullmq';
import { newConnection } from '../config/redis';
import { QUEUE_NAMES, DEFAULT_JOB_OPTIONS, JOB_TYPES, JobType, JobPayload } from '../config/queues';
import env from '../config/env';

const _queues = new Map<JobType, Queue<JobPayload>>();

function getQueue(jobType: JobType): Queue<JobPayload> {
  if (_queues.has(jobType)) return _queues.get(jobType)!;

  const q = new Queue<JobPayload>(QUEUE_NAMES[jobType], {
    connection: newConnection(),
    prefix: env.bullmq.prefix,
    defaultJobOptions: DEFAULT_JOB_OPTIONS,
  });

  _queues.set(jobType, q);
  return q;
}

export async function enqueue(
  jobType: JobType,
  payload: Partial<JobPayload> = {}
): Promise<Job<JobPayload>> {
  const q = getQueue(jobType);
  const data: JobPayload = { triggeredBy: 'scheduler', ...payload };
  const job = await q.add(jobType, data, DEFAULT_JOB_OPTIONS);
  console.log(`[Producer] Enqueued ${jobType} → job#${job.id}`);
  return job;
}

export async function getQueueCounts(
  jobType: JobType
): Promise<Record<string, number>> {
  const q = getQueue(jobType);
  return q.getJobCounts('waiting', 'active', 'completed', 'failed', 'delayed');
}

export async function closeAll(): Promise<void> {
  await Promise.all([..._queues.values()].map((q) => q.close()));
  _queues.clear();
}

export { getQueue, JOB_TYPES };
