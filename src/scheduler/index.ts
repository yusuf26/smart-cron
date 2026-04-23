import cron, { ScheduledTask } from 'node-cron';
import { loadCronConfigs, startChangesWatcher } from '../db/couchdb';
import { enqueue } from '../producers';
import { CODE_TO_JOB_TYPE, JobType } from '../config/queues';
import { buildCronEntries } from '../utils/scheduleConverter';

// Key: "<JobType>__<scheduleName>", e.g. "BDN_INBOUND__schedule-2"
const _tasks = new Map<string, ScheduledTask>();

let _stopWatcher: (() => void) | null = null;

// ─── Schedule reload ──────────────────────────────────────────────────────────

export async function reloadSchedules(): Promise<void> {
  console.log('[Scheduler] Loading cron configs from CouchDB...');

  let configs;
  try {
    configs = await loadCronConfigs();
  } catch (err) {
    console.error('[Scheduler] Failed to load configs:', (err as Error).message);
    return;
  }

  // Stop all existing tasks
  for (const [key, task] of _tasks) {
    task.stop();
    console.log(`[Scheduler] Stopped: ${key}`);
  }
  _tasks.clear();

  for (const iface of configs) {
    const jobType = CODE_TO_JOB_TYPE[iface.code];

    if (!jobType) {
      console.warn(`[Scheduler] Unknown interface code: "${iface.code}" — skipping`);
      continue;
    }

    let entries;
    try {
      entries = buildCronEntries(iface.schedules);
    } catch (err) {
      console.error(`[Scheduler] Failed to build cron for ${iface.code}:`, (err as Error).message);
      continue;
    }

    for (const { scheduleName, cronExpr } of entries) {
      if (!cron.validate(cronExpr)) {
        console.warn(`[Scheduler] Invalid cron "${cronExpr}" for ${jobType}/${scheduleName} — skipping`);
        continue;
      }

      const taskKey = `${jobType}__${scheduleName}`;

      const task = cron.schedule(cronExpr, async () => {
        console.log(`[Scheduler] Triggering ${jobType} (${scheduleName})`);
        try {
          await enqueue(jobType, {
            triggeredBy: 'scheduler',
            scheduleName,
            interfaceConfig: iface,
          });
        } catch (err) {
          console.error(`[Scheduler] Enqueue failed for ${taskKey}:`, (err as Error).message);
        }
      });

      _tasks.set(taskKey, task);
      console.log(`[Scheduler] ${taskKey} @ "${cronExpr}"`);
    }
  }

  console.log(`[Scheduler] Active tasks: ${_tasks.size}`);
  printScheduleSummary(configs.map((c) => ({ code: c.code, name: c.name })));
}

// ─── Changes feed ─────────────────────────────────────────────────────────────

/**
 * Start CouchDB changes watcher — auto-reloads schedules on config change.
 */
export function startWatcher(): void {
  if (_stopWatcher) {
    _stopWatcher();
  }
  _stopWatcher = startChangesWatcher(reloadSchedules);
}

// ─── Lifecycle ────────────────────────────────────────────────────────────────

export function stopAll(): void {
  for (const [, task] of _tasks) task.stop();
  _tasks.clear();
  if (_stopWatcher) {
    _stopWatcher();
    _stopWatcher = null;
  }
}

export function getActiveTasks(): string[] {
  return [..._tasks.keys()];
}

// ─── Debug helper ─────────────────────────────────────────────────────────────

function printScheduleSummary(interfaces: { code: string; name: string }[]): void {
  const groups = new Map<string, string[]>();
  for (const [key] of _tasks) {
    const [jobType, sched] = key.split('__');
    if (!groups.has(jobType)) groups.set(jobType, []);
    groups.get(jobType)!.push(sched);
  }
  console.log('[Scheduler] Summary:');
  for (const [jobType, scheds] of groups) {
    console.log(`  ${jobType}: ${scheds.join(', ')}`);
  }
}
