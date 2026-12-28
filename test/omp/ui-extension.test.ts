import { expect, spyOn, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createConnection } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import type { CompletionContext } from '../../src/app/actions.ts';
import install from '../../src/omp/ui-extension.ts';

type API = Parameters<typeof install>[0];
type Tool = Parameters<API['registerTool']>[0];
type User = { role: 'user'; attribution: 'agent' | 'user'; content: string };

function withExtension(role: 'main' | 'worker', run: (ui: Fixture) => Promise<void>, restored = false) {
  const root = mkdtempSync(join(tmpdir(), 'sa ui-'));
  const session = crypto.randomUUID();
  const ticket = role === 'worker' ? 'a'.repeat(32) : undefined;
  const dir = join(root, '.state');
  const config: Record<string, string | undefined> = {
    OMP_SA_UI_SESSION: session,
    OMP_SA_UI_ROLE: role,
    OMP_SA_UI_TICKET: ticket ?? '',
    OMP_SA_UI_STATE: dir,
  };
  if (restored) {
    const command = `env OMP_SA_UI_SESSION=${session} OMP_SA_UI_ROLE=${role} OMP_SA_UI_TICKET=${ticket ?? ''} 'OMP_SA_UI_STATE=${dir}' /usr/bin/omp`;
    config.SA_TEST_LAYOUT = JSON.stringify({ sessions: [{ tabs: [{ blocks: [
      { id: 1, cwd: root, command: 'omp unrelated' }, { id: 2, cwd: root, command },
    ] }] }] });
    writeFileSync(join(root, 'tern'), '#!/bin/sh\nprintf "%s\\n" "$SA_TEST_LAYOUT"\n', { mode: 0o700 });
    config.PATH = `${root}:${process.env.PATH}`;
    config.TERN_PANE = '2';
    config.TERN_HIBERNATE_RESUME = '1';
    for (const key of Object.keys(config)) if (key.startsWith('OMP_SA_UI_')) config[key] = undefined;
  }
  const handlers = new Map<string, (event: unknown) => unknown>();
  const tools = new Map<string, Tool>();
  const queue: User[] = [];
  let running = false;
  const ctx = {
    mode: 'tui',
    agent: { kind: 'main' },
    sessionManager: { getSessionId: () => session },
    isIdle: () => !running,
    hasPendingMessages: () => queue.length > 0,
  };
  const emit = (hook: string, event?: unknown) => handlers.get(hook)?.(event);
  let rejectEnqueue = false;
  const previous = Object.entries(config).map(([key, value]) => {
    const previousValue = process.env[key];
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
    return [key, previousValue] as const;
  });
  try {
    install({
      registerTool(tool) { tools.set(tool.name, tool); },
      on(event, handler) { handlers.set(event, payload => handler(payload as never, ctx)); },
      async sendUserMessage(content, { attribution, deliverAs }) {
        expect(deliverAs).toBe('followUp');
        if (rejectEnqueue) throw new Error('The OMP prompt was dropped');
        queue.push({ role: 'user', attribution, content });
      },
    });
  } finally {
    for (const [key, value] of previous) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }

  const socketPath = join(root, '.state', `v4-${session}.sock`);
  function deliver(id: string, completion: CompletionContext, expiresAt?: number) {
    const socket = createConnection(socketPath).setEncoding('utf8');
    const lines = createInterface({ input: socket })[Symbol.asyncIterator]();
    socket.once('connect', () => socket.write(`${JSON.stringify({
      id, op: 'deliver', role, session, ticket, prompt: 'Same prompt', completion, expiresAt,
    })}\n`));
    return {
      async next() {
        const line = await lines.next();
        if (line.done) throw new Error(`OMP closed ${id} before sending the next event`);
        return JSON.parse(line.value) as unknown;
      },
      disconnect() { socket.destroy(); },
    };
  }
  const submit: Fixture['submit'] = (tool, args, signal) =>
    tools.get(tool)!.execute(crypto.randomUUID(), args, signal, undefined, ctx);
  function start(): User {
    const message = queue.shift();
    if (!message) throw new Error('No follow-up from OMP to start');
    running = true;
    emit('context', { messages: [{ ...message }] });
    emit('message_start', { message });
    return message;
  }

  return (async () => {
    try {
      await emit('session_start');
      await run({ emit, deliver, start, submit, queue, idle: () => { running = false; },
        failEnqueue: fail => { rejectEnqueue = fail; } });
    } finally {
      emit('session_shutdown');
      rmSync(root, { recursive: true, force: true });
    }
  })();
}

type Fixture = {
  emit(hook: string, event?: unknown): unknown;
  deliver(id: string, completion: CompletionContext, expiresAt?: number): { next(): Promise<unknown>; disconnect(): void };
  start(): User;
  idle(): void;
  submit(tool: string, args: unknown, signal?: AbortSignal): Promise<{ content: [{ text: string }]; isError?: true }>;
  queue: readonly User[];
  failEnqueue(fail: boolean): void;
};

const firstDecision = { kind: 'ignore', reason: 'Not actionable' };
const finalText = { role: 'assistant', stopReason: 'stop', content: JSON.stringify({ kind: 'ignore', reason: 'Text only' }) };

test('tool completion publishes immediately and a follow-up does not inherit a previous loop end', () =>
  withExtension('main', async ({ deliver, start, emit, submit }) => {
    const first = deliver('first', { stage: 'candidate' });
    expect(await first.next()).toEqual({ id: 'first', type: 'accepted' });
    const earlier = start();
    expect(await first.next()).toEqual({ id: 'first', type: 'read' });
    const wrongStage = await submit('sa_reply', { text: 'Wrong stage' });
    expect(wrongStage.isError).toBe(true);
    expect(wrongStage.content[0].text).toContain('sa_decide');
    expect((await submit('sa_decide', { kind: 'accept', reason: 'Missing title and scope' })).isError).toBe(true);
    expect((await submit('sa_decide', firstDecision)).isError).toBeUndefined();
    expect(await first.next()).toEqual({ id: 'first', type: 'result', result: firstDecision });

    const next = deliver('second', { stage: 'report' });
    expect(await next.next()).toEqual({ id: 'second', type: 'accepted' });
    expect((await submit('sa_reply', { text: 'Old loop still running' })).isError).toBe(true);
    start();
    expect(await next.next()).toEqual({ id: 'second', type: 'read' });
    emit('agent_end', { messages: [earlier, finalText] });
    expect((await submit('sa_reply', { text: 'New work' })).isError).toBeUndefined();
    expect(await next.next()).toEqual({ id: 'second', type: 'result', result: { kind: 'reply', text: 'New work' } });
  }));

test('a manual prompt racing a queued dispatch cannot claim it even with identical text', () =>
  withExtension('main', async ({ deliver, start, emit, submit, queue }) => {
    const stream = deliver('dispatch', { stage: 'candidate' });
    expect(await stream.next()).toEqual({ id: 'dispatch', type: 'accepted' });
    const manual = { ...queue[0]!, attribution: 'user' };
    emit('message_start', { message: manual });
    emit('context', { messages: [manual] });
    expect((await submit('sa_decide', firstDecision)).isError).toBe(true);
    emit('agent_end', { messages: [manual, finalText] });

    const message = start();
    expect(await stream.next()).toEqual({ id: 'dispatch', type: 'read' });
    emit('message_start', { message: manual });
    expect((await submit('sa_decide', firstDecision)).isError).toBe(true);
    emit('agent_end', { messages: [message, manual, finalText] });
    expect(await stream.next()).toEqual({ id: 'dispatch', type: 'error', error: 'Another prompt entered the OMP turn' });
  }));

test('acknowledgement and structured progress arrive before the terminal work outcome', () =>
  withExtension('worker', async ({ deliver, start, submit }) => {
    const stream = deliver('work', { stage: 'work' });
    expect(await stream.next()).toEqual({ id: 'work', type: 'accepted' });
    start();
    expect(await stream.next()).toEqual({ id: 'work', type: 'read' });
    const ack = { text: 'I’ll check the account mapping.' };
    expect((await submit('sa_ack', ack)).isError).toBeUndefined();
    expect(await stream.next()).toEqual({ id: 'work', type: 'action', result: { kind: 'ack', ...ack } });
    expect((await submit('sa_ack', ack)).isError).toBe(true);
    const progress = { kind: 'progress', text: 'Found the source.', question: 'Which account should I use?' };
    expect((await submit('sa_report', progress)).isError).toBeUndefined();
    expect(await stream.next()).toEqual({ id: 'work', type: 'action', result: progress });
    const ready = { kind: 'ready', text: 'The mapping is corrected.' };
    expect((await submit('sa_report', ready)).isError).toBeUndefined();
    expect(await stream.next()).toEqual({ id: 'work', type: 'result', result: ready });
  }));

test('same-ID reconnects join an in-flight prompt and replay its committed terminal result', () =>
  withExtension('main', async ({ deliver, start, submit, queue }) => {
    const first = deliver('retry', { stage: 'candidate' });
    expect(await first.next()).toEqual({ id: 'retry', type: 'accepted' });
    first.disconnect();
    const listener = deliver('retry', { stage: 'candidate' });
    expect(await listener.next()).toEqual({ id: 'retry', type: 'accepted' });
    start();
    expect(await listener.next()).toEqual({ id: 'retry', type: 'read' });
    listener.disconnect();
    expect((await submit('sa_decide', firstDecision)).isError).toBeUndefined();

    const replay = deliver('retry', { stage: 'candidate' });
    expect(await replay.next()).toEqual({ id: 'retry', type: 'accepted' });
    expect(await replay.next()).toEqual({ id: 'retry', type: 'read' });
    expect(await replay.next()).toEqual({ id: 'retry', type: 'result', result: firstDecision });
    expect(queue).toEqual([]);
  }));

test('an enqueue rejection and a native abort leave the same delivery retryable', () =>
  withExtension('main', async ({ deliver, start, emit, submit, failEnqueue }) => {
    failEnqueue(true);
    const rejected = deliver('retry', { stage: 'candidate' });
    expect(await rejected.next()).toEqual({ id: 'retry', type: 'error', error: 'OMP could not enqueue the delivery' });
    failEnqueue(false);
    const first = deliver('retry', { stage: 'candidate' });
    expect(await first.next()).toEqual({ id: 'retry', type: 'accepted' });
    const interrupted = start();
    expect(await first.next()).toEqual({ id: 'retry', type: 'read' });
    expect((await submit('sa_decide', firstDecision, AbortSignal.abort())).isError).toBe(true);
    emit('agent_end', { messages: [interrupted, { role: 'assistant', stopReason: 'aborted' }] });
    expect(await first.next()).toEqual({ id: 'retry', type: 'error', error: 'The dispatched OMP turn was aborted' });

    const retry = deliver('retry', { stage: 'candidate' });
    expect(await retry.next()).toEqual({ id: 'retry', type: 'accepted' });
    const message = start();
    expect(message.content).not.toEqual(interrupted.content);
    expect(await retry.next()).toEqual({ id: 'retry', type: 'read' });
    expect((await submit('sa_decide', firstDecision)).isError).toBeUndefined();
    expect(await retry.next()).toEqual({ id: 'retry', type: 'result', result: firstDecision });
  }));

test('a restored Tern pane binds its own main session and receives a routing prompt', () =>
  withExtension('main', async ({ deliver, start, submit }) => {
    const stream = deliver('after-wake', { stage: 'candidate' });
    expect(await stream.next()).toEqual({ id: 'after-wake', type: 'accepted' });
    start();
    expect(await stream.next()).toEqual({ id: 'after-wake', type: 'read' });
    expect((await submit('sa_decide', firstDecision)).isError).toBeUndefined();
    expect(await stream.next()).toEqual({ id: 'after-wake', type: 'result', result: firstDecision });
  }, true));

test('an expired native main turn defers same and different IDs without adding to the OMP queue', () =>
  withExtension('main', async ({ deliver, start, idle, submit, queue }) => {
    const stage = { stage: 'candidate' } as const;
    let now = Date.now();
    const clock = spyOn(Date, 'now').mockImplementation(() => now);
    try {
      const expiresAt = now + 1;
      const expired = deliver('old', stage, expiresAt);
      expect(await expired.next()).toEqual({ id: 'old', type: 'accepted' });
      now = expiresAt;
      expect(await deliver('new', stage).next()).toEqual({ id: 'new', type: 'busy' });
      start();
      expect(await expired.next()).toEqual({ id: 'old', type: 'read' });
      expired.disconnect();
      expect(await deliver('old', stage).next()).toEqual({ id: 'old', type: 'busy' });
      expect(await deliver('new', stage).next()).toEqual({ id: 'new', type: 'busy' });
      expect(queue).toEqual([]);

      expect((await submit('sa_decide', firstDecision)).isError).toBeUndefined();
      const replay = deliver('old', stage);
      expect(await replay.next()).toEqual({ id: 'old', type: 'accepted' });
      expect(await replay.next()).toEqual({ id: 'old', type: 'read' });
      expect(await replay.next()).toEqual({ id: 'old', type: 'result', result: firstDecision });
      idle();
      expect(await deliver('new', stage, expiresAt).next()).toEqual({ id: 'new', type: 'busy' });
      expect(queue).toEqual([]);
      const next = deliver('new', stage, now + 1);
      expect(await next.next()).toEqual({ id: 'new', type: 'accepted' });
      start();
      expect(await next.next()).toEqual({ id: 'new', type: 'read' });
      await submit('sa_decide', firstDecision);
      expect(await next.next()).toEqual({ id: 'new', type: 'result', result: firstDecision });
    } finally { clock.mockRestore(); }
  }));

test('assistant JSON cannot become a routing decision', () => withExtension('main', async ({ deliver, start, emit }) => {
  const stream = deliver('dispatch', { stage: 'candidate' });
  expect(await stream.next()).toEqual({ id: 'dispatch', type: 'accepted' });
  const message = start();
  expect(await stream.next()).toEqual({ id: 'dispatch', type: 'read' });
  emit('agent_end', { messages: [{ ...message }, finalText] });
  expect(await stream.next()).toEqual({ id: 'dispatch', type: 'result',
    result: { kind: 'unavailable', reason: 'No routing decision submitted' } });
}));

test('a native continuation keeps the dispatch; an unsubmitted worker can leave only a waiting summary', () =>
  withExtension('worker', async ({ deliver, start, emit }) => {
    const stream = deliver('dispatch', { stage: 'work' });
    expect(await stream.next()).toEqual({ id: 'dispatch', type: 'accepted' });
    const message = start();
    expect(await stream.next()).toEqual({ id: 'dispatch', type: 'read' });
    emit('agent_end', { messages: [message, finalText], willContinue: true });
    emit('agent_end', { messages: [message, { ...finalText, content: 'I need the account identifier.' }] });
    expect(await stream.next()).toEqual({ id: 'dispatch', type: 'result',
      result: { kind: 'waiting', text: 'I need the account identifier.' } });
  }));
