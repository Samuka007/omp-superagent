import { execFile } from 'node:child_process';
import { createConnection, createServer, type Socket } from 'node:net';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { isAction, type CompletionContext, type DeliveryEvents, type TurnResult } from '../app/actions.ts';
import { inboxPath, readFrames, readinessPath, type DeliveryRequest, type UiBinding } from './inbox.ts';
import { stateDir, workspaceRoot } from '../infra/paths.ts';
import { ensurePrivateDir, prepareSocket } from '../infra/socket.ts';

const extension = join(import.meta.dir, 'ui-extension.ts');
const exec = promisify(execFile);
// Native omp turns run real tools; a Worker dispatch gets its own, much larger budget.
const mainTimeoutMs = 105_000;
const workerTimeoutMs = 1_800_000;
const maxResponseChars = 1_048_576;
const launches = new Map<string, Promise<void>>();

type Role = UiBinding['role'];
type PingRequest = { op: 'ping'; id: 'ping' };

type Failure = 'ui_invalid_session' | 'ui_aborted' | 'ui_timeout' | 'ui_busy' | 'ui_socket_failed' | 'ui_signal_failed'
  | 'ui_response_closed' | 'ui_response_invalid' | 'ui_agent_failed' | 'ui_tern_failed' | 'ui_tern_launch_failed';

class UiError extends Error {
  constructor(code: Failure) { super(code); }
}

function bindingFor(role: Role, session: string, ticket?: string): UiBinding {
  if (session.length !== 36 || !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(session)) {
    throw new UiError('ui_invalid_session');
  }
  if (role === 'main' && ticket === undefined) return { role, session };
  if (role === 'worker' && ticket?.length === 32 && /^[0-9a-f]+$/.test(ticket)) return { role, session, ticket };
  throw new UiError('ui_invalid_session');
}

function objectFromJson(text: string, failure: Failure): Record<string, unknown> {
  let value: unknown;
  try { value = JSON.parse(text); } catch { throw new UiError(failure); }
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new UiError(failure);
  return value as Record<string, unknown>;
}

async function tern(args: string[], signal: AbortSignal, failure: Failure = 'ui_tern_failed') {
  signal.throwIfAborted();
  try {
    const { stdout } = await exec('tern', args, { cwd: workspaceRoot, signal, timeout: 5_000, killSignal: 'SIGKILL' });
    return stdout;
  } catch {
    signal.throwIfAborted();
    throw new UiError(failure);
  }
}

function blockId(value: unknown) {
  const id = typeof value === 'number' && Number.isSafeInteger(value) && value > 0 ? String(value) : value;
  return typeof id === 'string' && /^[1-9][0-9]{0,19}$/.test(id) && !id.endsWith('\n') ? id : undefined;
}

type Layout = {
  sessions: { shown: boolean; tabs: { shown: boolean; blocks: {
    id: unknown; focused: boolean; command?: string; live?: boolean; hibernated?: boolean;
  }[] }[] }[];
};

async function paneState(signal: AbortSignal, binding: UiBinding, previous?: string) {
  const { sessions } = JSON.parse(await tern(['ls', '--json'], signal)) as Layout;
  const prefix = `env OMP_SA_UI_SESSION=${binding.session} `;
  let focused: string | undefined;
  let hasPrevious = false;
  let existing: { id: string; hibernated: boolean } | undefined;
  for (const session of sessions) for (const tab of session.tabs) for (const block of tab.blocks) {
    const id = blockId(block.id);
    if (previous && id === previous) hasPrevious = true;
    if (session.shown && tab.shown && block.focused) focused = id;
    if (id && (block.live || block.hibernated) && block.command?.startsWith(prefix)) {
      existing = { id, hibernated: block.hibernated === true };
    }
  }
  return { focused, hasPrevious, existing };
}

async function launch(binding: UiBinding, system: string, signal: AbortSignal) {
  const { focused: previous, existing } = await paneState(signal, binding);
  let id: string;
  if (existing) {
    // Join a pane that's already starting, or wake it without taking a second session lease.
    if (!existing.hibernated) return;
    id = existing.id;
    await tern(['focus', id], signal);
  } else {
    const omp = Bun.which('omp');
    if (!omp) throw new UiError('ui_tern_launch_failed');
    const result = await tern([
      'new', 'tab', 'sa-main', '--json', '--cwd', workspaceRoot, '--', 'env',
      `OMP_SA_UI_SESSION=${binding.session}`, `OMP_SA_UI_ROLE=${binding.role}`,
      `OMP_SA_UI_TICKET=${binding.ticket ?? ''}`, `OMP_SA_UI_STATE=${stateDir}`,
      omp, `--session-id=${binding.session}`, `--extension=${extension}`, `--append-system-prompt=${system}`,
    ], signal, 'ui_tern_launch_failed');
    const created = blockId(objectFromJson(result, 'ui_tern_launch_failed').block);
    if (!created) throw new UiError('ui_tern_launch_failed');
    id = created;
  }

  if (previous && previous !== id) {
    // Restore even if the launch was cancelled just after Tern created its block.
    // Do not move focus if the user has already moved it elsewhere.
    const cleanup = AbortSignal.timeout(5_000);
    try {
      const now = await paneState(cleanup, binding, previous);
      if (now.focused === id && now.hasPrevious) await tern(['focus', previous], cleanup);
    } catch { /* Best effort when the previous block is no longer available. */ }
  }
  if (existing) return;
  const name = binding.role === 'main' ? 'SA · Orchestrator' : `SA · Worker · ${binding.ticket.slice(0, 8)}`;
  const testRun = process.env.OMP_SA_TEST_RUN;
  await tern(['rename', id, testRun ? `${testRun} · ${name}` : name], signal).catch(() => signal.throwIfAborted());
}

// Only an absent listener permits a launch. A connected delivery uses OMP's inbox,
// regardless of whether its model is still generating for a previous prompt.
function tryRequest(binding: UiBinding, request: PingRequest, signal: AbortSignal): Promise<true | undefined>;
function tryRequest(binding: UiBinding, request: DeliveryRequest, signal: AbortSignal, events: DeliveryEvents): Promise<TurnResult | undefined>;
function tryRequest(binding: UiBinding, request: PingRequest | DeliveryRequest, signal: AbortSignal, events?: DeliveryEvents) {
  signal.throwIfAborted();
  const { promise, resolve, reject } = Promise.withResolvers<true | TurnResult | undefined>();
  const socket = createConnection(inboxPath(stateDir, binding.session));
  let done = false;
  let connected = false;
  const finish = (error?: unknown, response?: true | TurnResult) => {
    if (done) return;
    done = true;
    signal.removeEventListener('abort', abort);
    socket.destroy();
    if (error === undefined) resolve(response);
    else reject(error);
  };
  const abort = () => finish(signal.reason);
  socket.on('error', (error: NodeJS.ErrnoException) => {
    if (!connected && (error.code === 'ENOENT' || error.code === 'ECONNREFUSED')) finish();
    else finish(new UiError('ui_socket_failed'));
  });
  socket.once('close', () => finish(new UiError('ui_response_closed')));
  socket.once('connect', () => {
    connected = true;
    socket.write(`${JSON.stringify({ ...binding, ...request })}\n`);
  });
  let accepted = false;
  let read = false;
  readFrames(socket, maxResponseChars, frame => {
    try {
      if (frame.id !== request.id) throw new UiError('ui_response_invalid');
      if (frame.type === 'error' && typeof frame.error === 'string') throw new UiError('ui_agent_failed');
      if (request.op === 'ping' && frame.type === 'pong') {
        finish(undefined, true);
        return false;
      }
      if (events) {
        if (frame.type === 'busy' && binding.role === 'main' && !accepted) throw new UiError('ui_busy');
        if (frame.type === 'accepted' && !accepted) {
          accepted = true;
          events.accepted();
          return !done;
        }
        if (frame.type === 'read' && accepted && !read) {
          read = true;
          events.read();
          return !done;
        }
        const result = frame.result;
        if (read && result && typeof result === 'object' && 'kind' in result && typeof result.kind === 'string') {
          const submitted = result as TurnResult;
          if (frame.type === 'action' && isAction(submitted)) {
            events.action(submitted);
            return !done;
          }
          if (frame.type === 'result' && !isAction(submitted)) {
            finish(undefined, submitted);
            return false;
          }
        }
      }
      throw new UiError('ui_response_invalid');
    } catch (error) {
      finish(error);
      return false;
    }
  }, () => finish(new UiError('ui_response_invalid')));
  signal.addEventListener('abort', abort, { once: true });
  return promise;
}

async function launchReady(binding: UiBinding, system: string, signal: AbortSignal) {
  const up = readinessPath(stateDir, binding.session);
  try {
    ensurePrivateDir(stateDir);
    await prepareSocket(up);
  } catch {
    signal.throwIfAborted();
    throw new UiError('ui_signal_failed');
  }
  signal.throwIfAborted();

  const bound = Promise.withResolvers<void>();
  const ready = Promise.withResolvers<void>();
  const cancel = new AbortController();
  const server = createServer((socket: Socket) => {
    socket.on('error', () => socket.destroy());
    socket.destroy();
    ready.resolve();
  });
  const fail = (error: unknown) => {
    bound.reject(error);
    ready.reject(error);
  };
  const abort = () => fail(signal.reason);
  const error = () => fail(new UiError('ui_signal_failed'));
  server.on('error', error);
  signal.addEventListener('abort', abort, { once: true });

  // Join both promises before either can reject. The spawn cannot race listen().
  const launched = bound.promise.then(async () => {
    const startup = AbortSignal.any([signal, cancel.signal]);
    await launch(binding, system, startup);
    // An existing pane can bind its inbox between the initial probe and listen().
    if (await tryRequest(binding, { op: 'ping', id: 'ping' }, startup)) ready.resolve();
  });
  const complete = Promise.all([launched, ready.promise]);
  try {
    try { server.listen(up, bound.resolve); } catch { error(); }
    await complete;
  } finally {
    cancel.abort();
    signal.removeEventListener('abort', abort);
    ready.resolve();
    await Promise.all([launched.catch(() => {}), new Promise<void>(resolve => server.close(() => resolve()))]);
  }
}

function waitForLaunch(launching: Promise<void>, signal: AbortSignal) {
  signal.throwIfAborted();
  const { promise, reject } = Promise.withResolvers<never>();
  const abort = () => reject(signal.reason);
  signal.addEventListener('abort', abort, { once: true });
  return Promise.race([launching, promise]).finally(() => signal.removeEventListener('abort', abort));
}

function ensureSession(binding: UiBinding, system: string, signal: AbortSignal) {
  signal.throwIfAborted();
  const ongoing = launches.get(binding.session);
  if (ongoing) return waitForLaunch(ongoing, signal);
  const ping: PingRequest = { op: 'ping', id: 'ping' };
  // Tab startup belongs to the session, not the first request waiting for it.
  const startup = AbortSignal.timeout(mainTimeoutMs);
  const launching = (async () => {
    if (await tryRequest(binding, ping, startup) !== undefined) return;
    await launchReady(binding, system, startup);
    if (await tryRequest(binding, ping, startup) === undefined) throw new UiError('ui_socket_failed');
  })().finally(() => launches.delete(binding.session));
  launches.set(binding.session, launching);
  return waitForLaunch(launching, signal);
}

async function bounded<T>(abort: AbortSignal, timeoutMs: number, operation: (signal: AbortSignal) => Promise<T>): Promise<T> {
  const timeout = AbortSignal.timeout(timeoutMs);
  const signal = AbortSignal.any([abort, timeout]);
  try {
    const result = await operation(signal);
    signal.throwIfAborted();
    return result;
  } catch (error) {
    if (abort.aborted) throw new UiError('ui_aborted');
    if (timeout.aborted) throw new UiError('ui_timeout');
    if (error instanceof UiError) throw error;
    throw new UiError('ui_socket_failed');
  }
}

export function ensureMain(session: string, system: string, signal: AbortSignal): Promise<void> {
  return bounded(signal, mainTimeoutMs, abort => ensureSession(bindingFor('main', session), system, abort));
}

export async function uiTurn(role: Role, session: string, prompt: string, system: string, abort: AbortSignal,
  ticket: string | undefined, completion: CompletionContext, events: DeliveryEvents): Promise<TurnResult> {
  const binding = bindingFor(role, session, ticket);
  const timeoutMs = role === 'worker' ? workerTimeoutMs : mainTimeoutMs;
  const deliver = () => {
    const request: DeliveryRequest = { op: 'deliver', id: events.id, prompt, completion,
      ...(role === 'main' && { expiresAt: Date.now() + timeoutMs }) };
    return bounded(abort, timeoutMs, signal => tryRequest(binding, request, signal, events));
  };
  const response = await deliver();
  if (response !== undefined) return response;
  await bounded(abort, mainTimeoutMs, signal => ensureSession(binding, system, signal));
  const result = await deliver();
  if (result === undefined) throw new UiError('ui_socket_failed');
  return result;
}
