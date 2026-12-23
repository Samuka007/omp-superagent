import type { Database } from 'bun:sqlite';
import { UserError, followupOwners, key, latestAssignment, liveTicket, type AssessmentOutcome, type Candidate, type DomainEvent,
  type EngineForMainSession, type Repositories, type Ticket } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import type { DeliveryEvents, TurnResult } from '../actions.ts';
import { applyRoute, candidateEnvelope, followupEnvelope } from './assessment.ts';
import type { MessageView } from '../../sources/trigger.ts';
import type { ReportRun } from '../execution/executor.ts';
import { TurnFailure } from '../execution/effects.ts';
import type { turn } from '../dispatch.ts';
import type { SettingsController } from './policy.ts';
import type { Job, WorkQueue } from '../../infra/store.ts';

interface MainHost {
  db: Database;
  repo: Repositories;
  engine: EngineForMainSession;
  settings: Pick<SettingsController, 'assessment' | 'assess'>;
  jobs: Pick<WorkQueue, 'get' | 'remove'>;
  session: string;
  view: MessageView;
  signal: AbortSignal;
  run: typeof turn;
  enqueue(role: Job['role'], id: string, ref: string, payload?: unknown): void;
  nudge(): void;
  observe?(line: string): void;
}

const relayDropCodes = ['noAnswer', 'notAttention', 'notReady', 'noChannel', 'unknownTrigger', 'unknownTicket', 'ticketEnded', 'notQuestion'];

/** A report survives its worker, but not the authority to send it. Old queue rows keep their original identities. */
function reportTarget(job: Job, payload: ReportRun, ticket: Ticket): boolean {
  if (ticket.ended?.by === 'human') return false;
  if (payload.purpose === 'answer') return !!payload.triggerId && !!ticket.answers?.includes(payload.triggerId);
  const assignment = latestAssignment(ticket);
  if (payload.purpose === 'attention') {
    const attention = ticket.attention;
    return !!attention && attention.question === payload.question && (job.id === key('report', ticket.id, 'attention', attention.id)
      || (attention.triggerId === payload.triggerId && !!assignment && job.id === key('report', assignment.id, 'attention', payload.triggerId!)));
  }
  if (!assignment?.report) return false;
  const { report } = assignment;
  return report.state === 'ready' && (job.id === key('report', ticket.id, 'result', report.at)
    || (report.summary === payload.summary && job.id === key('report', assignment.id, 'result')));
}

export function createMain({ db, repo, engine, settings, jobs, session, view, signal, run, enqueue, nudge, observe }: MainHost) {
  const retainNotice = db.query(`INSERT OR IGNORE INTO domain VALUES ('followup-notice',?,'{}')`);
  let active: { id: string; controller: AbortController } | undefined;
  let attaching: string | undefined;
  const log = (line: string) => observe?.(`${new Date().toISOString()} ${line}`);
  const remove = (id: string) => { jobs.remove(id); };

  function request(candidate: Candidate) {
    const primary = candidate.thread.evaluating?.primary ?? candidate.triggers.at(-1)!.id;
    enqueue('router', candidate.evalId, primary);
  }

  function release(id: string) {
    remove(id);
    if (active?.id !== id) return;
    const { controller } = active;
    // The Engine calls release within a transaction. Rolled-back removals must not cancel a live turn.
    queueMicrotask(() => { if (!jobs.get(id)) controller.abort(); });
  }

  function notify(event: DomainEvent) {
    function queue(triggerId: string) {
      if (triggerId === attaching) return;
      const trigger = repo.triggers.get(triggerId);
      if (!trigger || !followupOwners(trigger, repo).some(id => liveTicket(repo.tickets.get(id)!))) return;
      const envelope = followupEnvelope(repo, trigger);
      if (envelope && retainNotice.run(triggerId).changes) enqueue('followup', key('followup', triggerId), triggerId, envelope);
    }
    if (event.type === 'trigger.received' || event.type === 'trigger.followup') queue(event.data.triggerId);
    if (event.type === 'ticket.resumed') {
      // More than one message may have queued while this ticket was ended and processing paused.
      const ticket = repo.tickets.get(event.data.ticketId)!;
      const pending = new Set(ticket.undelivered);
      for (const input of ticket.inputs) if (input.kind === 'trigger' && input.human && pending.has(input.id)) queue(input.triggerId);
    }
  }

  async function model(job: Job, envelope: unknown, abort: AbortSignal, accepted: DeliveryEvents['accepted'] = () => {}) {
    const { promise, reject } = Promise.withResolvers<never>();
    const cancel = () => reject(abort.reason);
    try {
      abort.throwIfAborted();
      abort.addEventListener('abort', cancel, { once: true });
      return await Promise.race([run('main', session, envelope, abort, { id: job.id, accepted, read() {}, action() {} }), promise]);
    } catch (error) { throw new TurnFailure(error); }
    finally { abort.removeEventListener('abort', cancel); }
  }

  async function assess(job: Job) {
    const candidate = engine.candidate(job.ref);
    if (candidate?.evalId !== job.id) return remove(job.id);
    const ref = `thread=${key('thread', candidate.thread.key).slice(0, 8)}`;
    const controller = new AbortController();
    active = { id: job.id, controller };
    const abort = AbortSignal.any([signal, controller.signal]);
    let delivered = false;
    const accepted = () => {
      if (delivered || abort.aborted || engine.candidate(job.ref)?.evalId !== job.id) return;
      engine.candidateDelivered(job.id);
      delivered = true;
      nudge();
    };
    const envelope = candidateEnvelope(repo, candidate, view);
    const inferred = candidate.strength === 'inferred';
    log(`router.start ${ref}`);
    let result: TurnResult;
    try {
      result = await model(job, inferred ? { ...envelope, assessment: settings.assessment() } : envelope, abort, accepted);
    } finally { active = undefined; }
    if (signal.aborted) return;
    if (abort.aborted || engine.candidate(job.ref)?.evalId !== job.id) return remove(job.id);
    // In-process callers may use a scripted turn with no separate transport acceptance event.
    accepted();
    if (!('reason' in result)) throw new TurnFailure();
    repo.atomic(() => {
      if (result.kind === 'assessment') {
        if (!inferred) throw new TurnFailure();
        let outcome: AssessmentOutcome;
        try { outcome = settings.assess(result); }
        catch (error) { throw new TurnFailure(error); }
        engine.decide(job.ref, { ...outcome, evalId: job.id });
      } else if (inferred && result.kind === 'accept') {
        engine.decide(job.ref, { evalId: job.id, kind: 'unavailable', reason: 'Inferred work requires an assessment' });
      } else {
        attaching = result.kind === 'attach' ? job.ref : undefined;
        try { applyRoute(engine, repo, job.ref, job.id, result); }
        finally { attaching = undefined; }
      }
      remove(job.id);
    });
    log(`router.report ${ref} ${result.kind}`);
  }

  async function followup(job: Job) {
    const trigger = repo.triggers.get(job.ref);
    if (!trigger) return remove(job.id);
    const live = followupEnvelope(repo, trigger, view);
    // Preserve the original fanout, but never replay an old binding as proof of identity.
    const envelope = live ?? (job.payload ? { ...JSON.parse(job.payload), messages: [view(trigger)] } : undefined);
    if (!envelope) return remove(job.id);
    log(`followup.start trigger=${job.ref.slice(0, 8)}`);
    const result = await model(job, envelope, signal);
    if (signal.aborted) return;
    repo.atomic(() => {
      if (live && result.kind === 'stop') applyRoute(engine, repo, trigger.id, undefined, result);
      remove(job.id);
    });
    log(`followup.report trigger=${job.ref.slice(0, 8)} ${result.kind}`);
  }

  async function relay(job: Job) {
    const payload = JSON.parse(job.payload!) as ReportRun;
    const { ticketId, purpose, triggerId, question, summary } = payload;
    const ticket = repo.tickets.get(ticketId);
    if (!ticket || !reportTarget(job, payload, ticket)) return remove(job.id);
    const origin = repo.triggers.get(triggerId ?? ticket.origin.triggerId);
    if (!origin) return remove(job.id);
    const ref = `ticket=${ticketId.slice(0, 8)}`;
    log(`report.start ${ref} ${purpose}`);
    const result = await model(job, { type: 'report', ticket: ticketId, purpose, summary,
      trigger: view(origin), ...(question ? { question } : {}) }, signal);
    if (signal.aborted) return;
    const current = repo.tickets.get(ticketId);
    if (result.kind === 'silent' || !current || !reportTarget(job, payload, current)) return remove(job.id);
    if (result.kind !== 'reply' || !result.text.trim()) throw new TurnFailure();
    const sent = repo.atomic(() => {
      try {
        engine.reply({ purpose, ticketId, text: result.text, ...(purpose === 'answer' ? { triggerId } : {}), ...(question ? { question } : {}) });
      } catch (error) {
        if (!(error instanceof UserError) || !relayDropCodes.includes(error.code)) throw error;
        log(`report.dropped ${ref} ${error.code}`);
        return remove(job.id);
      }
      remove(job.id);
      return true;
    });
    if (sent) log(`report.sent ${ref} ${purpose}`);
  }

  function execute(job: Job) {
    if (job.role === 'router') return assess(job);
    if (job.role === 'followup') return followup(job);
    return relay(job);
  }

  return { request, release, notify, execute };
}
