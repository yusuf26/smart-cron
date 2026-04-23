import Fastify, { FastifyInstance } from 'fastify';
import { enqueue, getQueueCounts } from '../producers';
import { reloadSchedules, getActiveTasks } from '../scheduler';
import { JOB_TYPES, JobType, JobPayload } from '../config/queues';
import { getRecentByJobType } from '../db/bucket';
import env from '../config/env';

interface TriggerBody {
  jobType: JobType;
  payload?: Partial<JobPayload>;
}

export function buildApp(): FastifyInstance {
  const app = Fastify({ logger: true });

  // ── Health ─────────────────────────────────────────────────────────────────
  app.get('/health', async () => ({
    status: 'ok',
    ts: new Date().toISOString(),
  }));

  // ── Queue info ────────────────────────────────────────────────────────────
  app.get('/queues', async () =>
    JOB_TYPES.map((type) => ({
      jobType: type,
      queue: `q:${type.toLowerCase().replace('_', ':')}`,
    }))
  );

  app.get<{ Params: { jobType: string } }>('/queues/:jobType/counts', async (req, reply) => {
    const { jobType } = req.params;
    if (!(JOB_TYPES as readonly string[]).includes(jobType)) {
      return reply.code(404).send({ error: `Unknown jobType: ${jobType}` });
    }
    const counts = await getQueueCounts(jobType as JobType);
    return { jobType, counts };
  });

  // ── Manual trigger ────────────────────────────────────────────────────────
  app.post<{ Body: TriggerBody }>('/jobs/trigger', async (req, reply) => {
    const { jobType, payload = {} } = req.body ?? {};
    if (!jobType || !(JOB_TYPES as readonly string[]).includes(jobType)) {
      return reply.code(400).send({
        error: `Invalid or missing jobType. Valid: ${JOB_TYPES.join(', ')}`,
      });
    }
    // For manual triggers, interfaceConfig may not be present — handled in worker
    const job = await enqueue(jobType, {
      triggeredBy: 'manual-api',
      ...payload,
    } as JobPayload);
    return { jobId: job.id, jobType, status: 'queued' };
  });

  // ── Scheduler ─────────────────────────────────────────────────────────────
  app.post('/scheduler/reload', async () => {
    await reloadSchedules();
    return { status: 'reloaded', activeTasks: getActiveTasks() };
  });

  app.get('/scheduler/tasks', async () => ({
    count: getActiveTasks().length,
    activeTasks: getActiveTasks(),
  }));

  // ── Bucket ────────────────────────────────────────────────────────────────
  app.get<{ Params: { jobType: string }; Querystring: { limit?: string } }>(
    '/bucket/:jobType',
    async (req, reply) => {
      const { jobType } = req.params;
      const limit = parseInt(req.query.limit ?? '50', 10);

      if (!(JOB_TYPES as readonly string[]).includes(jobType)) {
        return reply.code(404).send({ error: `Unknown jobType: ${jobType}` });
      }

      const entries = await getRecentByJobType(jobType as JobType, limit);
      return { jobType, count: entries.length, entries };
    }
  );

  return app;
}

export async function startApi(): Promise<FastifyInstance> {
  const app = buildApp();
  await app.listen({ port: env.api.port, host: env.api.host });
  return app;
}
