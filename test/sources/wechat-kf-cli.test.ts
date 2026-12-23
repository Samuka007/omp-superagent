import { expect, test } from 'bun:test';
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { KfApi, KfLimiter } from '../../src/sources/wechat-kf/api.ts';
import { kfClient } from '../../src/sources/wechat-kf/client.ts';
import { Providers } from '../../src/sources/registry.ts';

const config = { corpId: 'ww_test', openKfId: 'wk_test', secret: 'private_secret' };
const cli = join(import.meta.dir, '../../src/cli.ts');

async function execute(dir: string, args: string[], input = '') {
  const child = Bun.spawn([process.execPath, cli, 'kf', ...args], {
    env: { ...process.env, OMP_SA_UI_STATE: dir }, cwd: dir, stdin: Buffer.from(input), stdout: 'pipe', stderr: 'pipe',
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited,
  ]);
  if (code !== 0) throw new Error(stderr);
  return JSON.parse(stdout);
}

function budget() {
  let now = 0;
  const limiter = new KfLimiter(() => now, async delay => { now += delay; });
  return { limiter, get time() { return now; } };
}

test('CLI and locally executed Bun scripts keep native payloads and share authentication with the receiver', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'kf-cli-'));
  const clock = budget();
  const calls: { at: number; path: string; token: string | null; data: unknown }[] = [];
  const api = new KfApi(config, new AbortController().signal, async (url, init) => {
    calls.push({ at: clock.time, path: url.pathname, token: url.searchParams.get('access_token'),
      data: init?.body ? JSON.parse(String(init.body)) : null });
    if (url.pathname.endsWith('gettoken')) return Response.json({ errcode: 0, access_token: 'private_token', expires_in: 7200 });
    return Response.json({ errcode: 0, has_more: 0, next_cursor: 'next', msg_list: [{ msgtype: 'future_type', payload: { x: 42 } }] });
  }, clock.limiter);
  const server = Bun.serve({ unix: join(dir, 'control.sock'), fetch: req => api.handle(req) });
  try {
    await api.read('live');
    const data = { open_kfid: config.openKfId, cursor: 'manual', limit: 5 };
    const page = await execute(dir, ['POST', 'kf/sync_msg', '--data', '-'], JSON.stringify(data));
    expect(page.msg_list).toEqual([{ msgtype: 'future_type', payload: { x: 42 } }]);
    const script = `const { open_kfid } = await kf.info();
      const page = await kf.request('POST','kf/sync_msg',{data:{open_kfid,token:'event'}});
      console.log(JSON.stringify(page.msg_list.map(m => m.payload.x)));`;
    expect(await execute(dir, ['code', '-'], script)).toEqual([42]);
    await writeFile(join(dir, 'inspect.ts'), 'const result: {open_kfid:string} = await kf.info(); console.log(JSON.stringify(result))');
    expect(await execute(dir, ['code', 'inspect.ts'])).toEqual({ open_kfid: config.openKfId });
    expect(calls.map(c => c.token)).toEqual([null, 'private_token', 'private_token', 'private_token']);
    expect(calls[2]!.data).toEqual(data);
    expect(calls[2]!.at - calls[1]!.at).toBeGreaterThanOrEqual(6000);
    expect(calls[3]!.at - calls[2]!.at).toBe(200);
  } finally { await server.stop(true); await rm(dir, { recursive: true, force: true }); }
});

test('media stays binary on download and round trips via multipart upload, including a JSON attachment', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'kf-media-'));
  const payload = Buffer.from('{"errcode": 123, "text": "attachment"}');
  let uploaded: Buffer | undefined;
  const api = new KfApi(config, new AbortController().signal, async (url, init) => {
    if (url.pathname.endsWith('gettoken')) return Response.json({ errcode: 0, access_token: 'private_token', expires_in: 7200 });
    if (url.pathname === '/cgi-bin/media/get' && url.searchParams.get('media_id') === 'file+id') {
      return new Response(payload, { headers: { 'Content-Type': 'application/json', 'Content-Disposition': 'attachment; filename=unsafe.json' } });
    }
    if (url.pathname === '/cgi-bin/media/upload' && url.searchParams.get('type') === 'file' && init?.body instanceof FormData) {
      const file = init.body.get('media');
      if (file instanceof Blob) uploaded = Buffer.from(await file.arrayBuffer());
      return Response.json({ type: 'file', media_id: 'new-id' });
    }
    return Response.json({ errcode: 40007, errmsg: 'never echo private_token' });
  }, budget().limiter);
  const socket = join(dir, 'control.sock');
  const server = Bun.serve({ unix: socket, fetch: req => api.handle(req) });
  try {
    const args = ['GET', 'media/get', '--query', '{"media_id":"file+id"}', '--out', 'attachment'];
    const file = join(dir, 'attachment');
    expect(await execute(dir, args)).toEqual({ path: 'attachment', bytes: payload.length });
    expect((await stat(file)).mode & 0o777).toBe(0o600);
    await expect(execute(dir, args)).rejects.toThrow('EEXIST');
    expect(await readFile(file)).toEqual(payload);
    expect(await execute(dir, ['POST', 'media/upload', '--query', '{"type":"file"}', '--file', 'attachment']))
      .toEqual({ type: 'file', media_id: 'new-id' });
    expect(uploaded).toEqual(payload);
    await expect(kfClient(socket).request('GET', 'media/get', { query: { media_id: 'invalid' }, out: join(dir, 'bad') }))
      .rejects.toMatchObject({ details: { errcode: 40007 } });
    expect(await Bun.file(join(dir, 'bad')).exists()).toBe(false);
  } finally { await server.stop(true); await rm(dir, { recursive: true, force: true }); }
});

test('concurrent requests share one token refresh and compete for distinct time slots', async () => {
  let now = 0;
  let refreshes = 0;
  const sent: number[] = [];
  const limiter = new KfLimiter(() => now, async ms => {
    const until = now + ms;
    await Promise.resolve();
    now = Math.max(now, until);
  });
  const api = new KfApi(config, new AbortController().signal, async url => {
    if (url.pathname.endsWith('gettoken')) {
      refreshes++;
      return Response.json({ errcode: 0, access_token: 'token', expires_in: 7200 });
    }
    sent.push(now);
    return Response.json({ errcode: 0, account_list: [] });
  }, limiter);
  const responses = await Promise.all(Array.from({ length: 3 }, () =>
    api.handle(new Request('http://localhost/kf/kf/account/list', { method: 'POST', body: '{}' }))));
  expect(responses.map(r => r.status)).toEqual([200, 200, 200]);
  expect(refreshes).toBe(1);
  expect(sent).toEqual([200, 400, 600]);
});

test('rejects foreign endpoints and caller credentials; on 45009 other callers share the cooldown', async () => {
  let count = 0;
  const api = new KfApi(config, new AbortController().signal, async url => {
    count++;
    if (url.pathname.endsWith('gettoken')) return Response.json({ errcode: 0, access_token: 'private_token', expires_in: 7200 });
    return Response.json({ errcode: 45009, errmsg: 'do not pass through private_token' });
  }, budget().limiter);
  const call = (path: string) => api.handle(new Request('http://localhost/kf/' + path, { method: 'POST', body: '{}' }));
  for (const path of ['user/list', 'kf/%2e%2e/gettoken', 'kf/account/list?access_token=override', 'https://elsewhere.invalid/']) {
    expect((await call(path)).status).toBe(400);
  }
  expect(count).toBe(0);
  const response = await call('kf/sync_msg');
  expect(response.status).toBe(429);
  expect(await response.json()).toEqual({ errcode: 45009 });
  await expect(api.read('receiver')).rejects.toMatchObject({ code: 45009 });
  expect(count).toBe(2);
  const providers = new Providers('.', () => null);
  expect((await providers.kfRequest(new Request('http://localhost/kf/info'))).status).toBe(503);
});
