/** Dispatches durable effects only after the domain's synchronous transaction commits. */
import type { Database } from 'bun:sqlite';
import { followupOwners, key, latestAssignment, liveTicket, type Engine, type Repositories }
  from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { commandText, mayStop } from '../routing/assessment.ts';
import type { Job, WorkQueue } from '../../infra/store.ts';

/** Stored work is retried after 2 seconds, then after a delay that doubles up to a minute (docs/003-execution.md). */
export const RETRY_BASE_MS = 2_000;
export const RETRY_MAX_MS = 60_000;
/** A job reports an error among the system problems after failing three times in a row. */
export const PROBLEM_ATTEMPTS = 3;
/** A passing worker-turn failure is tried again first, three times with a growing backoff (docs/003). */
export const WORKER_RETRIES = 3;

export function backoffMs(attempts: number): number {
  return Math.min(RETRY_BASE_MS * 2 ** Math.max(0, attempts - 1), RETRY_MAX_MS);
}

/** A claim survives a crash; a restart re-queues what the interrupted run held. */
export function recoverQueue(db: Database): void {
  db.run('UPDATE jobs SET claimed=0 WHERE claimed=1');
}

export const isDue = (job: Job, now: number): boolean => !job.claimed && job.due <= now;

/** Earliest future wake for an unclaimed job or a pending reply. */
export function nextWakeAt(jobs: readonly Job[], now: number, replyDue?: number): number | undefined {
  let next = replyDue !== undefined && replyDue > now ? replyDue : undefined;
  for (const job of jobs) {
    if (!job.claimed && job.due > now && (next === undefined || job.due < next)) next = job.due;
  }
  return next;
}

/** A turn could not start or complete and may be retried from its persisted job. */
export class TurnFailure extends Error {
  constructor(error?: unknown) {
    super(error instanceof Error && /^ui_[a-z_]+$/.test(error.message) ? error.message : 'turn_failed');
  }
}

/** Inputs did not reach an existing worker. The Ticket shows this separately from a failed turn. */
export class DeliveryFailure extends TurnFailure {}

interface EffectsHost {
  db: Database;
  repo: Repositories;
  jobs: WorkQueue;
  engine: Engine;
  signal: AbortSignal;
  settings: () => { paused: boolean; maxWorkers: number };
  run: (job: Job) => Promise<void>;
  replies?: { flush(signal: AbortSignal): Promise<void>; nextDue?(): number | undefined };
  observe?: (line: string) => void;
}

export function createEffects({ repo, jobs, engine, signal, settings, run, replies, observe }: EffectsHost) {
  const inFlight = new Set<Promise<void>>();
  const workers = new Set<string>();
  let mainRunning = false;
  let replyTurn: AbortController | undefined;
  let flushRequested = false;
  let replyRetryAt = 0;
  let started = false;
  let stopped = signal.aborted;
  let active: Promise<void> | undefined;
  let notify: (() => void) | undefined;
  let timer: { at: number; handle: ReturnType<typeof setTimeout> } | undefined;
  let failure: { error: unknown } | undefined;

  function stop() {
    stopped = true;
    clearTimeout(timer?.handle);
    timer = undefined;
    replyTurn?.abort();
    notify?.();
  }
  signal.addEventListener('abort', stop, { once: true });

  function kick() {
    if (!started || stopped) return;
    if (!active) {
      active = Promise.resolve().then(drain);
      // Nudges are often fire-and-forget. Explicit wakes still receive the original rejection.
      void active.catch(error => console.error(`SA_ERROR wake ${error instanceof Error ? error.message : 'failed'}`));
    }
    notify?.();
  }

  function nudge() {
    flushRequested = !!replies;
    kick();
  }

  function wake() {
    started = true;
    nudge();
    return active ?? Promise.resolve();
  }

  function track(task: Promise<void>, release: () => void) {
    const done = task.catch(error => { failure ??= { error }; }).finally(() => {
      release();
      inFlight.delete(done);
      kick();
    });
    inFlight.add(done);
  }

  async function runJob(job: Job) {
    const retryingDelivery = job.role === 'worker' && job.attempts > 0 && !!repo.tickets.get(job.ref)?.delivery;
    try { await run(job); }
    catch (error) {
      const turnError = error instanceof TurnFailure ? error : undefined;
      if (stopped || !jobs.get(job.id)?.claimed) {
        if (!turnError) throw error;
        return;
      }
      if (job.role !== 'worker' && turnError?.message === 'ui_busy') {
        jobs.retry(job.id, job.attempts, Date.now() + RETRY_BASE_MS);
        return;
      }
      const delivery = job.role === 'worker' && turnError instanceof DeliveryFailure;
      // Keep delivery and turn failure streaks separate when an Input finally reaches the worker.
      const attempts = job.role === 'worker' && retryingDelivery !== delivery ? 1 : job.attempts + 1;
      const exhausted = job.role === 'worker' && turnError && !delivery && attempts > WORKER_RETRIES ? turnError : undefined;
      repo.atomic(() => {
        if (job.role === 'worker' && (delivery || exhausted)) {
          const ticket = repo.tickets.get(job.ref);
          const assignment = ticket && latestAssignment(ticket);
          if (!ticket || !liveTicket(ticket) || assignment?.id !== job.id || assignment.state === 'ended') {
            jobs.remove(job.id);
            return;
          }
          if (delivery) engine.deliveryFailed(job.ref, job.id, turnError.message);
          else if (exhausted) {
            engine.report(job.ref, { state: 'failed', summary: exhausted.message === 'turn_failed' ? 'worker failed' : exhausted.message });
            engine.turnEnded(job.ref, job.id);
          }
        }
        if (exhausted) jobs.remove(job.id);
        else jobs.retry(job.id, attempts, Date.now() + backoffMs(attempts));
      });
      if (!turnError) throw error;
      if (!delivery && (exhausted || attempts >= PROBLEM_ATTEMPTS)) {
        console.error(`SA_ERROR ${job.role} ${turnError.message} ref=${key('job', job.ref).slice(0, 8)}`);
        observe?.(`${new Date().toISOString()} ${job.role}.retry attempts=${attempts}`);
      }
    }
  }

  async function flush(channel: NonNullable<EffectsHost['replies']>, replySignal: AbortSignal) {
    try {
      await channel.flush(replySignal);
      replyRetryAt = 0;
    } catch (error) {
      if (replySignal.aborted) return;
      // The channel handles send retries. Throttle an unexpected flush failure if it kept due rows.
      replyRetryAt = Date.now() + RETRY_BASE_MS;
      console.error(`SA_ERROR replies flush ${error instanceof Error ? error.message : 'failed'}`);
    }
  }

  function humanWake(job: Job): boolean {
    const ticket = repo.tickets.get(job.ref);
    if (!ticket?.undelivered.length) return false;
    const assignment = latestAssignment(ticket);
    if (assignment?.id !== job.id || assignment.state !== 'running') return false;
    const pending = new Set(ticket.undelivered);
    return ticket.inputs.some(input => pending.has(input.id)
      && (input.kind === 'text' || (input.kind === 'trigger' && input.human && !input.context)));
  }

  function gatedWorkers(queue: readonly Job[]) {
    const gated = new Set<string>();
    for (const job of queue) {
      if (job.role !== 'followup') continue;
      const trigger = repo.triggers.get(job.ref);
      if (trigger && mayStop(commandText(trigger))) for (const id of followupOwners(trigger, repo)) gated.add(id);
    }
    return gated;
  }

  function dispatch(at: number, maxWorkers: number): number | undefined {
    const queue = jobs.list();
    let next: number | undefined;
    const earlier = (due: number) => { if (next === undefined || due < next) next = due; };
    // All relays share one main Session. A role's oldest row holds its place during backoff,
    // without blocking ready rows of another role.
    if (!mainRunning) {
      const seen = new Set<Job['role']>();
      for (const job of queue) {
        if (job.role === 'worker' || seen.has(job.role)) continue;
        seen.add(job.role);
        if (job.claimed) continue;
        if (job.due > at) { earlier(job.due); continue; }
        if (!jobs.claim(job.id)) continue;
        mainRunning = true;
        track(runJob(job), () => { mainRunning = false; });
        break;
      }
    }

    if (workers.size < maxWorkers + 1) {
      const priority: Job[] = [];
      const ordinary: Job[] = [];
      let gated: Set<string> | undefined;
      for (const job of queue) {
        if (job.role !== 'worker' || job.claimed || workers.has(job.ref)) continue;
        if ((gated ??= gatedWorkers(queue)).has(job.ref)) continue;
        if (humanWake(job)) priority.push(job);
        else ordinary.push(job);
      }
      function admit(rows: Job[], limit: number) {
        for (const job of rows) {
          if (workers.size >= limit) break;
          if (workers.has(job.ref)) continue;
          if (job.due > at) { earlier(job.due); continue; }
          if (!jobs.claim(job.id)) continue;
          workers.add(job.ref);
          track(runJob(job), () => { workers.delete(job.ref); });
        }
      }
      admit(priority, maxWorkers + 1);
      admit(ordinary, maxWorkers);
    }

    if (replies && !replyTurn) {
      const due = flushRequested ? at : replies.nextDue?.();
      if (due !== undefined) {
        const ready = flushRequested ? at : Math.max(due, replyRetryAt);
        if (ready > at) earlier(ready);
        else {
          flushRequested = false;
          replyTurn = new AbortController();
          track(flush(replies, replyTurn.signal), () => { replyTurn = undefined; });
        }
      }
    }
    // Unlike job backoff, a delivered Eval can expire even if the main lane is still busy.
    for (const { evaluating } of repo.threads.active()) {
      if (evaluating?.delivered) earlier(Date.parse(evaluating.deadline));
    }
    return next;
  }

  function schedule(at: number | undefined) {
    if (stopped || at === timer?.at) return;
    clearTimeout(timer?.handle);
    timer = undefined;
    if (at === undefined) return;
    const handle = setTimeout(() => {
      timer = undefined;
      kick();
    }, Math.min(2_147_483_647, Math.max(0, at - Date.now())));
    handle.unref?.();
    timer = { at, handle };
  }

  async function drain() {
    try {
      while (!stopped) {
        const pulse = Promise.withResolvers<void>();
        notify = pulse.resolve;
        // The core must observe both pause and resume to persist and shift Eval deadlines.
        engine.evaluateDue();
        const { paused, maxWorkers } = settings();
        if (paused) {
          replyTurn?.abort();
          schedule(undefined);
        } else schedule(dispatch(Date.now(), maxWorkers));
        // A due but gated row is idle, not something to spin on while waiting for a slot or timer.
        if (!inFlight.size) break;
        await pulse.promise;
      }
      if (failure) {
        const error = failure.error;
        failure = undefined;
        throw error;
      }
    } finally {
      notify = undefined;
      active = undefined;
    }
  }

  return {
    wake, nudge,
    async close() {
      stop();
      signal.removeEventListener('abort', stop);
      try { await active; }
      finally { await Promise.all(inFlight); }
    },
  };
}
