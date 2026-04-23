import type { InterfaceSchedule } from '../db/couchdb';

/**
 * Parse "HH:MM" string → { hour, minute }
 */
function parseTime(timeStr: string): { hour: number; minute: number } {
  const [h, m] = timeStr.split(':').map(Number);
  return { hour: h, minute: m };
}

/**
 * Convert a single time-window schedule to a node-cron expression.
 *
 * Examples:
 *   { interval: "6", start: "00:00", end: "04:00" } → "* /6 0-3 * * *"
 *   { interval: "3", start: "05:00", end: "20:00" } → "* /3 5-19 * * *"
 *   { interval: "20", start: "21:00", end: "23:59" } → "* /20 21-23 * * *"
 *
 * End time is treated as EXCLUSIVE on the hour boundary:
 *   "04:00" end → last active hour is 3  (so "04:xx" is NOT covered)
 *   "23:59" end → last active hour is 23 (special end-of-day case)
 */
export function toCronExpression(schedule: InterfaceSchedule): string {
  if (schedule.UoMInterval !== 'minute') {
    throw new Error(`Unsupported UoMInterval: ${schedule.UoMInterval}`);
  }

  const interval = parseInt(schedule.interval, 10);
  if (isNaN(interval) || interval < 1) {
    throw new Error(`Invalid interval: ${schedule.interval}`);
  }

  const start = parseTime(schedule.start);
  const end = parseTime(schedule.end);

  // If end is on exact hour boundary (xx:00) and not midnight → end hour is exclusive
  // e.g. end "04:00" → hours 0-3.  end "23:59" → hours 21-23.
  const endHour =
    end.minute === 0 && !(end.hour === 0 && end.minute === 0)
      ? end.hour - 1
      : end.hour;

  if (start.hour > endHour) {
    throw new Error(
      `Invalid time window: start "${schedule.start}" is after effective end hour ${endHour}`
    );
  }

  // node-cron format: second(opt) minute hour dom month dow
  // Using 5-field: "*/N startH-endH * * *"
  const hourRange =
    start.hour === endHour ? String(start.hour) : `${start.hour}-${endHour}`;

  return `*/${interval} ${hourRange} * * *`;
}

/**
 * Convert all schedules for an interface into an array of { cronExpr, scheduleName }.
 */
export function buildCronEntries(
  schedules: InterfaceSchedule[]
): Array<{ scheduleName: string; cronExpr: string }> {
  return schedules.map((s) => ({
    scheduleName: s.name,
    cronExpr: toCronExpression(s),
  }));
}
