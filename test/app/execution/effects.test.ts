import { Database } from 'bun:sqlite';
import { expect, test } from 'bun:test';
import { Engine, latestAssignment, type Trigger } from '../../../../dsh-superagent-prototype/src/core/index.ts';
import { createEffects, DeliveryFailure, recoverQueue, RETRY_BASE_MS, TurnFailure, WORKER_RETRIES } from '../../../src/app/execution/effects.ts';
import { storage, type Job } from '../../../src/infra/store.ts';

interface ReplyChannel {
  flush(signal: AbortSignal): Promise<void>;
  nextDue?(): number | undefined;
}

function fixture(db: Database) {
  const { repo, jobs } = storage(db);
  const settings = { paused: false, maxWorkers: 2 };
  const clock = { at: Date.now() };
  const engine = new Engine({
    repo, now: () => new Date(clock.at).toISOString(),
    policy: () => ({
      version: 'test', paused: settings.paused, evalTimeoutMs: 30_000,
      gate: trigger => ({ admissible: true, strength: 'explicit', basis: {
        via: 'addressed', addressed: 'direct', sender: trigger.actor.id,
      } }),
      revalidate: () => true, admitsInferred: () => false,
    }),
    scope: { scope: () => ({ listened: true, observed: false }) },
    assessor: { request() {} }, executor: { start() {}, deliver() {}, stop() {} },
    outbox: { send() {}, status() { return undefined; }, withdraw() {} },
  });
  function receive(id: string, thread = id, text = id) {
    const trigger: Trigger = { id, source: 'local', threads: [{ source: 'local', id: thread }],
      actor: { source: 'local', id: 'owner' }, human: true, addressed: 'direct',
      at: new Date(clock.at).toISOString(), text, meta: {} };
    engine.receive(trigger);
  }
  function ticket(name: string, running = false) {
    receive(name);
    const { ticketId } = engine.decide(name, { kind: 'accept', title: name, scope: 'test task', reason: 'requested' });
    const id = ticketId!;
    const assignment = latestAssignment(repo.tickets.get(id)!)!.id;
    if (running) {
      engine.assignmentStarted(id, assignment);
      engine.report(id, { state: 'waiting', summary: 'Waiting for input' });
    }
    return { id, assignment };
  }
  function open(run: (job: Job) => Promise<void>, replies?: ReplyChannel) {
    recoverQueue(db);
    const controller = new AbortController();
    const effects = createEffects({ db, repo, jobs, engine, signal: controller.signal, settings: () => settings, run, replies });
    return { ...effects, close() { controller.abort(); return effects.close(); } };
  }
  return { engine, repo, jobs, settings, clock, receive, ticket, open };
}

test('failed relays block only later relays of the same kind, including after restart', async () => {
  using db = new Database(':memory:');
  const { jobs, open } = fixture(db);
  const calls: string[] = [];
  async function run(job: Job) {
    calls.push(job.id);
    if (job.id === 'old' && job.attempts === 0) throw new TurnFailure(new Error('ui_timeout'));
    jobs.remove(job.id);
  }
  jobs.put('old', 'report', 'first');
  jobs.put('later', 'report', 'second');
  jobs.put('candidate', 'router', 'third');
  let effects = open(run);
  try {
    const before = Date.now();
    await effects.wake();
    expect(calls).toEqual(['old', 'candidate']);
    expect(jobs.get('old')).toMatchObject({ attempts: 1, claimed: 0 });
    expect(jobs.get('old')!.due).toBeGreaterThanOrEqual(before + RETRY_BASE_MS);
    await effects.close();

    // The failed row becomes due again; restart also releases a claim left by an interrupted relay.
    jobs.retry('old', 1, 0);
    jobs.claim('old');
    effects = open(run);
    await effects.wake();
    expect(calls).toEqual(['old', 'candidate', 'old', 'later']);
    expect(jobs.list()).toEqual([]);
  } finally { await effects.close(); }
});

test('native main backpressure keeps its failure streak and leaves other roles runnable', async () => {
  using db = new Database(':memory:');
  const { jobs, open } = fixture(db);
  jobs.put('busy', 'report', 'first');
  jobs.retry('busy', 5, 0);
  jobs.put('route', 'router', 'second');
  const effects = open(async job => {
    if (job.id === 'busy') throw new TurnFailure(new Error('ui_busy'));
    jobs.remove(job.id);
  });
  try {
    const before = Date.now();
    await effects.wake();
    const after = Date.now();
    expect(jobs.get('route')).toBeNull();
    expect(jobs.get('busy')).toMatchObject({ attempts: 5, claimed: 0 });
    expect(jobs.get('busy')!.due).toBeGreaterThanOrEqual(before + RETRY_BASE_MS);
    expect(jobs.get('busy')!.due).toBeLessThanOrEqual(after + RETRY_BASE_MS);
  } finally { await effects.close(); }
});

test('human input and status take priority over launches and can use one extra slot', async () => {
  using db = new Database(':memory:');
  const { engine, jobs, settings, receive, ticket, open } = fixture(db);
  settings.maxWorkers = 1;
  const busy = ticket('busy');
  const launch = ticket('launch');
  const person = ticket('person', true);
  const status = ticket('status', true);
  receive('human-message', 'person', 'Please add another example');
  expect(engine.requestStatus(status.id)).toBe(true);
  const beginBusy = Promise.withResolvers<void>();
  const endBusy = Promise.withResolvers<void>();
  const beginPerson = Promise.withResolvers<void>();
  const endPerson = Promise.withResolvers<void>();
  const beginStatus = Promise.withResolvers<void>();
  const endStatus = Promise.withResolvers<void>();
  const calls: string[] = [];
  const effects = open(async job => {
    calls.push(job.ref);
    if (job.ref === busy.id) { beginBusy.resolve(); await endBusy.promise; }
    if (job.ref === person.id) { beginPerson.resolve(); await endPerson.promise; }
    if (job.ref === status.id) { beginStatus.resolve(); await endStatus.promise; }
    jobs.remove(job.id);
  });
  try {
    jobs.put(busy.assignment, 'worker', busy.id);
    const drain = effects.wake();
    await beginBusy.promise;
    jobs.put(launch.assignment, 'worker', launch.id);
    jobs.put(person.assignment, 'worker', person.id);
    jobs.put(status.assignment, 'worker', status.id);
    effects.nudge();
    await beginPerson.promise;
    expect(calls).toEqual([busy.id, person.id]);

    endBusy.resolve();
    await beginStatus.promise;
    expect(calls).toEqual([busy.id, person.id, status.id]);
    endStatus.resolve();
    endPerson.resolve();
    await drain;
    expect(calls).toEqual([busy.id, person.id, status.id, launch.id]);
  } finally {
    endBusy.resolve(); endPerson.resolve(); endStatus.resolve();
    await effects.close();
  }
});

test('a new assignment waits for the previous turn on its ticket, not for another ticket', async () => {
  using db = new Database(':memory:');
  const { jobs, open } = fixture(db);
  const first = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const other = Promise.withResolvers<void>();
  const calls: string[] = [];
  jobs.put('previous', 'worker', 'ticket');
  const effects = open(async job => {
    calls.push(job.id);
    if (job.id === 'previous') { first.resolve(); await release.promise; }
    if (job.id === 'other') other.resolve();
    jobs.remove(job.id);
  });
  try {
    const drain = effects.wake();
    await first.promise;
    jobs.remove('previous');
    jobs.put('replacement', 'worker', 'ticket');
    jobs.put('other', 'worker', 'other-ticket');
    effects.nudge();
    await other.promise;
    expect(calls).toEqual(['previous', 'other']);
    release.resolve();
    await drain;
    expect(calls).toEqual(['previous', 'other', 'replacement']);
  } finally { release.resolve(); await effects.close(); }
});

test('only a potential stop notice in backoff gates its ticket, while ordinary input still runs', async () => {
  using db = new Database(':memory:');
  const { jobs, receive, ticket, open } = fixture(db);
  const ordinary = ticket('ordinary', true);
  const stopping = ticket('stopping', true);
  receive('clarification', 'ordinary', 'Please add another example');
  receive('stop-request', 'stopping', 'stop');
  jobs.put('notice-ordinary', 'followup', 'clarification');
  jobs.retry('notice-ordinary', 1, Date.now() + 60_000);
  jobs.put('notice-stop', 'followup', 'stop-request');
  jobs.put(ordinary.assignment, 'worker', ordinary.id);
  jobs.put(stopping.assignment, 'worker', stopping.id);
  const calls: string[] = [];
  const effects = open(async job => { calls.push(job.id); jobs.remove(job.id); });
  try {
    await effects.wake();
    expect(calls).toEqual([ordinary.assignment]);
    jobs.retry('notice-ordinary', 1, 0);
    await effects.wake();
    expect(calls).toEqual([ordinary.assignment, 'notice-ordinary', 'notice-stop', stopping.assignment]);
  } finally { await effects.close(); }
});

test('pausing aborts the current reply drain, holds new work, and shifts a delivered Eval deadline', async () => {
  using db = new Database(':memory:');
  const { engine, repo, jobs, settings, clock, receive, open } = fixture(db);
  receive('candidate');
  engine.evaluateDue();
  const evalId = engine.candidate('candidate')!.evalId;
  engine.candidateDelivered(evalId);
  const deadline = Date.parse(repo.threads.get('local:candidate')!.evaluating!.deadline);
  const flushing = Promise.withResolvers<AbortSignal>();
  const calls: string[] = [];
  let flushes = 0;
  const effects = open(async job => { calls.push(job.id); jobs.remove(job.id); }, {
    async flush(signal) {
      if (++flushes !== 1) return;
      const done = Promise.withResolvers<void>();
      signal.addEventListener('abort', () => done.resolve(), { once: true });
      flushing.resolve(signal);
      await done.promise;
    },
  });
  try {
    const drain = effects.wake();
    const replySignal = await flushing.promise;
    clock.at += 1_000;
    settings.paused = true;
    jobs.put('report', 'report', 'ticket');
    expect(effects.wake()).toBe(drain);
    await drain;
    expect(replySignal.aborted).toBe(true);
    clock.at += 70_000;
    await effects.wake();
    expect(calls).toEqual([]);
    expect(flushes).toBe(1);
    expect(engine.candidate('candidate')?.evalId).toBe(evalId);

    settings.paused = false;
    await effects.wake();
    expect(calls).toEqual(['report']);
    expect(flushes).toBe(2);
    expect(Date.parse(repo.threads.get('local:candidate')!.evaluating!.deadline)).toBe(deadline + 70_000);
  } finally { await effects.close(); }
});

test('input delivery keeps retrying on its Ticket; worker failures have a separate retry threshold', async () => {
  using db = new Database(':memory:');
  const { engine, repo, jobs, receive, ticket, open } = fixture(db);
  const work = ticket('worker', true);
  receive('new-input', 'worker');
  jobs.put(work.assignment, 'worker', work.id);
  let deliver = false;
  const effects = open(async job => {
    if (!deliver) throw new DeliveryFailure(new Error('ui_busy'));
    const waiting = repo.tickets.get(work.id)!.undelivered;
    if (waiting.length) engine.inputsDelivered(job.ref, job.id, waiting);
    throw new TurnFailure(new Error('ui_turn_failed'));
  });
  try {
    for (let i = 0; i <= WORKER_RETRIES; i++) {
      await effects.wake();
      expect(repo.tickets.get(work.id)?.delivery?.error).toBe('ui_busy');
      expect(latestAssignment(repo.tickets.get(work.id)!)?.report?.state).toBe('waiting');
      expect(jobs.get(work.assignment)?.attempts).toBe(i + 1);
      jobs.retry(work.assignment, i + 1, 0);
    }
    deliver = true;
    for (let i = 0; i < WORKER_RETRIES; i++) {
      await effects.wake();
      expect(repo.tickets.get(work.id)?.delivery).toBeUndefined();
      expect(jobs.get(work.assignment)?.attempts).toBe(i + 1);
      jobs.retry(work.assignment, i + 1, 0);
    }
    await effects.wake();
    expect(jobs.get(work.assignment)).toBeNull();
    expect(latestAssignment(repo.tickets.get(work.id)!)?.report).toMatchObject({ state: 'failed', summary: 'ui_turn_failed' });
  } finally { await effects.close(); }
});

test('a nudge during a failed reply flush survives it without blocking the main Session', async () => {
  using db = new Database(':memory:');
  const { jobs, open } = fixture(db);
  const flushing = Promise.withResolvers<void>();
  const failFlush = Promise.withResolvers<void>();
  const main = Promise.withResolvers<void>();
  let flushed = false;
  let flushes = 0;
  const effects = open(async job => { jobs.remove(job.id); main.resolve(); }, {
    async flush() {
      if (++flushes === 1) {
        flushing.resolve();
        await failFlush.promise;
        throw new Error('reply transport unavailable');
      }
      flushed = true;
    },
  });
  try {
    const drain = effects.wake();
    await flushing.promise;
    jobs.put('main', 'router', 'candidate');
    effects.nudge();
    await main.promise;
    expect(flushed).toBe(false);
    failFlush.resolve();
    await drain;
    expect(flushes).toBe(2);
    expect(flushed).toBe(true);
  } finally { failFlush.resolve(); await effects.close(); }
});

test('a reply deadline missed by the previous flush starts another without a nudge', async () => {
  using db = new Database(':memory:');
  const { open } = fixture(db);
  let due: number | undefined;
  let flushes = 0;
  const effects = open(async () => { throw new Error('unexpected job'); }, {
    nextDue: () => due,
    async flush() { due = ++flushes === 1 ? Date.now() - 1 : undefined; },
  });
  try {
    await effects.wake();
    expect(flushes).toBe(2);
  } finally { await effects.close(); }
});
