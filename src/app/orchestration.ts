import type { Database } from 'bun:sqlite';
import { Engine, key, latestAssignment, runningAssignment, type Assignment, type Decision, type OutboundMessage,
  type ReceiveResult, type Repositories, type Ticket, type Trigger } from '../../../dsh-superagent-prototype/src/core/index.ts';
import { createExecutor } from './execution/executor.ts';
import { createEffects, recoverQueue } from './execution/effects.ts';
import { createMain } from './routing/main.ts';
import { startMain, turn } from './dispatch.ts';
import { createOutbox, type ReplyChannel } from './delivery/outbox.ts';
import { SettingsController } from './routing/policy.ts';
import type { Message } from '../sources/registry.ts';
import { sourceMessages, sourceTrigger } from '../sources/trigger.ts';
import { storage, type Collection, type Job } from '../infra/store.ts';

export interface MessageBus {
  engine: Engine;
  repo: Repositories;
  settings: SettingsController;
  receive(source: string, message: Message): ReceiveResult;
  receiveTrigger(trigger: Trigger): ReceiveResult;
  wake(): Promise<void>;
  /** Eager launch of the shared main Session; model doubles do not need to start a UI. */
  start(): Promise<void>;
  mainSession: string;
  drafts: Collection<OutboundMessage>;
  decisions: Collection<Decision>;
  close(): Promise<void>;
}

export function messages(db: Database, observe?: (line: string) => void, run: typeof turn = turn,
  replies?: ReplyChannel, owner?: string): MessageBus {
  const { repo, drafts, decisions, session, jobs } = storage(db);
  const settings = new SettingsController(db, repo, owner);
  const shutdown = new AbortController();
  const { signal } = shutdown;
  const mainSession = session('orchestrator');
  // The Engine compares read, delivery and report facts by strictly ordered timestamps.
  let lastAt = 0;
  const now = () => new Date(lastAt = Math.max(Date.now(), lastAt + 1)).toISOString();
  let wakeEffects: (() => void) | undefined;
  const nudge = () => wakeEffects?.();
  const enqueue = (role: Job['role'], id: string, ref: string, payload?: unknown) => {
    jobs.put(id, role, ref, payload);
    nudge();
  };
  const work = (ticket: Ticket, assignment: Assignment) => enqueue('worker', assignment.id, ticket.id);
  const engine: Engine = new Engine({
    repo, now, scope: settings.scope, policy: () => settings.policy(),
    prepareTicket(ticket, outcome) {
      if (outcome.note) ticket.inputs.push({ id: key('input', ticket.id, 'routing-note'), kind: 'note', text: outcome.note, at: ticket.createdAt });
      return ticket;
    },
    assessor: { request: candidate => main.request(candidate), release: id => main.release(id) },
    executor: {
      start: work, deliver: work,
      stop: (_, assignment) => {
        const claimed = jobs.get(assignment.id)?.claimed;
        jobs.remove(assignment.id);
        if (claimed) queueMicrotask(() => { if (!jobs.get(assignment.id)) executor.stop(assignment.id); });
      },
    },
    outbox: createOutbox(db, drafts, nudge, replies),
    emit(event) {
      main.notify(event);
      const ticket = 'ticketId' in event.data ? ` ticket=${event.data.ticketId.slice(0, 8)}` : '';
      const kind = event.type === 'decision.recorded' ? ` ${event.data.kind}` : '';
      const line = `${event.at} ${event.type}${ticket}${kind}`;
      console.log(`SA_DOMAIN ${line}`);
      observe?.(line);
    },
  });
  const view = sourceMessages(owner);
  const main = createMain({ db, repo, engine, settings, jobs, session: mainSession, view, signal, run, enqueue, nudge, observe });
  const executor = createExecutor({ repo, engine, jobs, session, view, drafts, signal, run, enqueue, observe,
    instructions: ticket => settings.instructions(ticket) });

  repo.atomic(() => {
    recoverQueue(db);
    const open = repo.tickets.open();
    for (const ticket of open) lastAt = Math.max(lastAt, Date.parse(ticket.updatedAt));
    // An interrupted assignment can be replaced under the same ticket Session and retry state.
    for (const ticket of open) {
      const running = runningAssignment(ticket);
      if (!running) continue;
      const interrupted = jobs.get(running.id);
      // Older workers left a resumed handback waiting. Repair only the exact, settled
      // turn: an ordinary waiting report or a later input must keep its assignment.
      if (!interrupted && !ticket.undelivered.length && !ticket.attention && running.report?.state === 'waiting') {
        const resumed = ticket.inputs.at(-1), input = ticket.inputs.at(-2);
        if (resumed?.kind === 'resumed' && input?.kind === 'trigger' && input.triggerId === resumed.triggerId
          && input.deliveredTo === running.id && input.readAt) {
          const handback = repo.triggers.disposition(input.triggerId)?.handbacks?.find(h => h.ticketId === ticket.id);
          if (handback && handback.at >= input.readAt && handback.reason === running.report.summary) {
            engine.report(ticket.id, { state: 'dropped', summary: handback.reason });
            continue;
          }
        }
      }
      engine.assignmentInterrupted(ticket.id, running.id);
      const replacement = latestAssignment(repo.tickets.get(ticket.id)!)!;
      if (replacement.id !== running.id && interrupted) {
        jobs.resume(replacement.id, interrupted.attempts, interrupted.due, interrupted.payload);
        jobs.remove(running.id);
      }
    }
  });

  const effects = createEffects({ db, repo, jobs, engine, signal, settings: () => settings.get(),
    run: job => job.role === 'worker' ? executor.execute(job) : main.execute(job), replies, observe });
  wakeEffects = effects.nudge;
  settings.bind(engine);

  function receiveTrigger(trigger: Trigger) {
    const result = engine.receive(trigger);
    if (result === 'stored') nudge();
    return result;
  }

  return {
    engine, repo, settings, receiveTrigger, drafts, decisions, mainSession, wake: effects.wake,
    receive: (source, message) => receiveTrigger(sourceTrigger(source, message, now())),
    start: () => startMain(mainSession, signal),
    close() {
      shutdown.abort();
      return effects.close();
    },
  };
}
