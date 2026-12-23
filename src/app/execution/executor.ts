import { followupOwners, key, latestAssignment, threadKey, waitsForPerson, type EngineForExecutor,
  type OutboundMessage, type Repositories, type Ticket, type TicketInput, type Trigger, type WorkerReport }
  from '../../../../dsh-superagent-prototype/src/core/index.ts';
import type { DeliveryEvents, TurnResult } from '../actions.ts';
import { DeliveryFailure, TurnFailure } from './effects.ts';
import type { turn } from '../dispatch.ts';
import type { Collection, Job, WorkQueue } from '../../infra/store.ts';
import type { MessageView } from '../../sources/trigger.ts';

/** A persisted relay retries independently of the turn that produced it. */
export interface ReportRun {
  ticketId: string;
  purpose: 'answer' | 'result' | 'attention';
  triggerId?: string;
  question?: string;
  summary: string;
}

interface WorkerRun {
  inputIds?: string[];
  // A resumed assignment may stay open just to read the other pending human messages.
  resumed?: true;
  // Older queued rows stored these IDs in their acknowledgement continuation.
  resume?: { inputIds: string[] };
}

interface ExecutorHost {
  repo: Repositories;
  engine: EngineForExecutor;
  jobs: WorkQueue;
  session(role: string): string;
  view: MessageView;
  drafts: Collection<OutboundMessage>;
  signal: AbortSignal;
  run: typeof turn;
  enqueue(role: Job['role'], id: string, ref: string, payload?: unknown): void;
  observe?(line: string): void;
  instructions(ticket: Ticket): string[];
}

const sameActor = (a: Trigger['actor'], b: Trigger['actor']) => a.source === b.source && a.id === b.id;

export function createExecutor({ repo, engine, jobs, session, view, drafts, signal, run, enqueue, observe, instructions }: ExecutorHost) {
  const active = new Map<string, AbortController>();

  function content(trigger: Trigger) {
    const { actor, at, human } = trigger;
    return { ...view(trigger, repo), actor, at, human, thread: threadKey(trigger.threads[0]!) };
  }

  function current(job: Job) {
    const ticket = repo.tickets.get(job.ref);
    const assignment = ticket && latestAssignment(ticket);
    if (ticket && !ticket.ended && assignment?.id === job.id && assignment.state !== 'ended') return { ticket, assignment };
  }

  function owns(ticket: Ticket, trigger: Trigger) {
    return followupOwners(trigger, repo).includes(ticket.id);
  }

  /** Only an existing thread with local evidence of the same principal may become context. */
  function contextThread(ticket: Ticket, thread: string) {
    const record = repo.threads.get(thread);
    const principal = ticket.mandate.actor;
    if (!record || record.key !== threadKey(record.ref) || record.ref.source !== principal.source) return;
    if (record.subscriptions.includes(ticket.id)) return;
    let known = false;
    for (const id of record.subscriptions) {
      const other = repo.tickets.get(id);
      if (!other) continue;
      if (!sameActor(other.mandate.actor, principal)) return;
      known = true;
    }
    const seen = [...record.pending, ...(record.evaluating?.triggerIds ?? []),
      ...repo.decisions.byThread(thread).flatMap(decision => decision.triggerIds)];
    for (const id of seen) {
      const trigger = repo.triggers.get(id);
      if (!trigger) continue;
      if (sameActor(trigger.actor, principal)) known = true;
      else if (trigger.human) return;
    }
    if (known || record.correlated.some(id => {
      const other = repo.threads.get(id);
      return other?.ref.source === principal.source && other.subscriptions.includes(ticket.id) && !other.context?.includes(ticket.id);
    })) return record.ref;
  }

  function report(ticket: Ticket, update: WorkerReport) {
    // The same words asked of a different requester must not reuse a pending reply in the old conversation.
    if (update.question && update.question === ticket.attention?.question
      && update.askedBy && update.askedBy !== ticket.attention.triggerId) {
      engine.report(ticket.id, { state: update.state, summary: update.summary, question: null });
    }
    const updated = engine.report(ticket.id, update);
    const question = update.question && updated.attention;
    if (!question || question.id === ticket.attention?.id) return updated;
    const trigger = repo.triggers.get(question.triggerId ?? ticket.origin.triggerId);
    if (trigger?.channel) enqueue('report', key('report', ticket.id, 'attention', question.id), ticket.id, {
      ticketId: ticket.id, purpose: 'attention', triggerId: trigger.id, question: question.question, summary: update.summary,
    } satisfies ReportRun);
    return updated;
  }

  async function execute(job: Job) {
    if (signal.aborted) return;
    const running = current(job);
    if (!running) return jobs.remove(job.id);
    const { ticket, assignment } = running;
    const id = ticket.id;
    const prior = job.payload ? JSON.parse(job.payload) as WorkerRun : undefined;
    const priorIds = prior?.inputIds ?? prior?.resume?.inputIds;
    const inputs = new Map(ticket.inputs.map(input => [input.id, input]));
    const undelivered = new Set(ticket.undelivered);
    const pending = ticket.undelivered.flatMap(id => inputs.get(id) ?? []);
    const isRecovery = (input: TicketInput) => input.kind === 'text' && ticket.assignments.some(a => input.id === key('input', id, 'restart', a.id));
    const recovery = pending.filter(isRecovery);
    const note = inputs.get(key('input', id, 'routing-note'));
    const earlier = priorIds?.flatMap(id => inputs.get(id) ?? []);
    const bootstrap = assignment.state === 'pending' && ticket.assignments.length === 1 && !assignment.report;
    let input = earlier?.find(item => item.kind !== 'resumed' && !isRecovery(item));
    let resumeInput = earlier?.find(item => item.kind === 'resumed');
    if (!priorIds && !bootstrap) {
      const held = waitsForPerson(ticket);
      for (const item of pending) {
        if (isRecovery(item)) continue;
        if (item.kind === 'resumed') {
          const matching = pending.find(candidate => candidate.kind === 'trigger' && candidate.triggerId === item.triggerId);
          if (matching) { input = matching; resumeInput = item; break; }
        } else if (!held || (item.kind === 'trigger' && item.human && !item.context)) { input = item; break; }
      }
    }
    if (!priorIds && !input && !recovery.length && assignment.state !== 'pending') return jobs.remove(job.id);
    const resumed = !!resumeInput || prior?.resumed === true;
    const selected = priorIds ?? [resumeInput?.id, input?.id].filter((value): value is string => !!value);
    const newRecovery = recovery.filter(item => !selected.includes(item.id));
    const inputIds = newRecovery.length ? [...selected, ...newRecovery.map(item => item.id)] : selected;
    const delivered = inputIds.filter(id => undelivered.has(id));
    const recoveryNote = recovery.at(-1) ?? earlier?.findLast(isRecovery);
    const trigger = input?.kind === 'trigger' ? repo.triggers.get(input.triggerId) : undefined;
    const origin = repo.triggers.get(ticket.origin.triggerId)!;
    const owned = (live: Ticket) => input?.kind === 'trigger' && !input.context && trigger && owns(live, trigger) ? trigger : undefined;
    const requester = (live: Ticket) => input ? owned(live) : origin.human ? origin : undefined;
    // Already-read inputs remain in session history after a restart. Repeat the resumed request with its marker so the
    // replacement turn can still decide and, if necessary, hand back that specific input rather than the origin.
    const showInput = input && (resumed || input.kind !== 'trigger' || undelivered.has(input.id) || input.deliveredTo === assignment.id);
    const followups = !input || !showInput ? [] : trigger && input.kind === 'trigger'
      ? [{ ...content(trigger), ...(input.note ? { note: input.note } : {}),
        ...(input.context || (trigger.human && !owned(ticket)) ? { context: true } : {}) }]
      : [{ id: input.id, text: input.kind === 'text' || input.kind === 'note' ? input.text : input.kind,
        ...(input.kind === 'policy-changed' ? { effect: input.effect } : {}) }];
    const inputActor = (trigger ?? (!input ? origin : undefined))?.actor;
    const claimant = requester(ticket);
    const acknowledged = !!claimant && !!drafts.get(key('ack', claimant.id));
    const ref = `ticket=${id.slice(0, 8)}`;
    const controller = new AbortController();
    const turnSignal = AbortSignal.any([signal, controller.signal]);
    const deliveryId = key('worker-turn', assignment.id, ...inputIds);
    let accepted = false;
    let read = false;
    let finished = false;
    const live = () => !finished && !turnSignal.aborted ? current(job) : undefined;

    const events: DeliveryEvents = {
      id: deliveryId,
      accepted() {
        if (accepted || !live()) return;
        repo.atomic(() => {
          if (assignment.state === 'pending') engine.assignmentStarted(id, assignment.id);
          engine.inputsDelivered(id, assignment.id, delivered);
        });
        accepted = true;
      },
      read() {
        if (read || !live()) return;
        events.accepted();
        engine.inputsRead(id, inputIds);
        read = true;
      },
      action(result) {
        const active = live();
        if (!active) return;
        repo.atomic(() => {
          const ticket = active.ticket;
          if (result.kind === 'ack') {
            const target = requester(ticket);
            if (!target?.channel || !result.text.trim() || drafts.get(key('ack', target.id))) return;
            engine.reply({ purpose: 'acknowledgement', ticketId: id, triggerId: target.id, text: result.text });
            observe?.(`${new Date().toISOString()} worker.ack ${ref}`);
          } else if (result.kind === 'progress' && result.text.trim()) {
            const target = requester(ticket);
            const question = result.question === null ? null : target ? result.question?.trim() || undefined : undefined;
            report(ticket, { state: 'progress', summary: result.text, question, askedBy: question && target?.channel ? target.id : undefined });
          } else if (result.kind === 'follow') {
            const thread = contextThread(ticket, result.thread);
            if (thread) engine.followForContext(id, thread);
          } else if (result.kind === 'unrelated' && result.text.trim()) {
            const thread = repo.threads.get(result.thread);
            if (thread?.subscriptions.includes(id) && !origin.threads.some(ref => threadKey(ref) === thread.key)
              && !ticket.follows?.some(follow => follow.thread === thread.key)) engine.markUnrelated(id, thread.key, result.text);
          }
        });
      },
    };

    // The selected Inputs remain tied to the claimed row even after acceptance removes them from undelivered.
    // A failed retry must not accidentally take a later human message as its current reply target.
    if (inputIds !== prior?.inputIds) repo.atomic(() => {
      jobs.resume(job.id, job.attempts, job.due, JSON.stringify({ inputIds, ...(resumed ? { resumed: true } : {}) } satisfies WorkerRun));
      jobs.claim(job.id);
    });
    observe?.(`${new Date().toISOString()} worker.start ${ref}${acknowledged ? ' ack' : ''}`);
    active.set(job.id, controller);
    try {
      let result: TurnResult;
      try {
        result = await run('worker', session(`worker:${id}`), {
          type: 'work', ticket: id, scope: ticket.mandate.scope, actor: ticket.mandate.actor, originTriggerId: origin.id,
          ...(inputActor ? { inputActor } : {}),
          original: ticket.origin.triggerIds.map(triggerId => {
            const original = repo.triggers.get(triggerId)!;
            return { ...content(original), ...(triggerId !== origin.id && (!original.human || !sameActor(original.actor, origin.actor))
              ? { context: true } : {}) };
          }),
          followups, ...(resumed ? { resumed: true } : {}), acknowledged,
          canAcknowledge: !!claimant?.channel && !acknowledged, canHandback: !!owned(ticket),
          ...(note?.kind === 'note' && !input ? { note: note.text } : {}),
          ...(recoveryNote?.kind === 'text' ? { recovery: recoveryNote.text } : {}),
          instructions: instructions(ticket),
        }, turnSignal, events);
      } catch (error) {
        if (!live()) return;
        if (!accepted && assignment.state === 'running' && delivered.length) throw new DeliveryFailure(error);
        throw new TurnFailure(error);
      }
      if (!live()) return;
      switch (result.kind) {
        case 'ready': case 'blocked': case 'waiting': case 'failed': case 'dropped': case 'handback': break;
        default: throw new TurnFailure();
      }
      if (!result.text.trim() || (accepted && !read)) throw new TurnFailure();
      repo.atomic(() => {
        // A scripted adapter without delivery hooks can return a valid terminal result directly.
        if (!accepted) events.read();
        const ticket = current(job)!.ticket;
        jobs.remove(job.id);
        const target = requester(ticket);
        const handedBack = result.kind === 'handback' && input?.kind === 'trigger' && target;
        if (handedBack) engine.handback(id, handedBack.id, result.text);
        const remaining = new Set(ticket.undelivered);
        const more = ticket.inputs.some(item => {
          if (item.kind !== 'trigger' || !item.human || item.context || !remaining.has(item.id)) return false;
          const trigger = repo.triggers.get(item.triggerId);
          return !!trigger && owns(ticket, trigger);
        });
        const kind = result.kind;
        const outcome = kind === 'handback' ? (resumed && handedBack ? 'dropped' : 'waiting') : kind;
        const state = more && (outcome === 'ready' || outcome === 'dropped') ? 'waiting' : outcome;
        const answer = kind === 'ready' && (result.purpose !== 'result' || more) && target?.channel ? target : undefined;
        const question = kind === 'ready' ? null
          : kind === 'blocked' && target ? (result.question ?? result.text).trim() || undefined : undefined;
        const updated = report(ticket, { state, summary: result.text, question,
          ...(question && target?.channel ? { askedBy: target.id } : {}), ...(answer ? { answers: answer.id } : {}) });
        if (answer) enqueue('report', key('report', id, 'answer', answer.id), id,
          { ticketId: id, purpose: 'answer', triggerId: answer.id, summary: result.text } satisfies ReportRun);
        else if (state === 'ready' && kind === 'ready' && result.purpose === 'result' && origin.channel
          && (!input || (input.kind === 'trigger' && !input.context && (!trigger?.human || target)))) {
          enqueue('report', key('report', id, 'result', latestAssignment(updated)!.report!.at), id,
            { ticketId: id, purpose: 'result', summary: result.text } satisfies ReportRun);
        }
        if (!updated.ended) {
          engine.turnEnded(id, assignment.id);
          // An input that arrived while the row was claimed could not add another row ahead of this one.
          if (updated.undelivered.length) {
            const stillResumed = resumed && more && (outcome === 'dropped' || !target);
            enqueue('worker', assignment.id, id, stillResumed ? { resumed: true } satisfies WorkerRun : undefined);
          }
        }
      });
      observe?.(`${new Date().toISOString()} worker.report ${ref} ${result.kind}`);
    } finally {
      finished = true;
      active.delete(job.id);
    }
  }

  return { execute, stop(assignmentId: string) { active.get(assignmentId)?.abort(); } };
}
