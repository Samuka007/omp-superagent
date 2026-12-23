import { open, unlink } from 'node:fs/promises';
import { basename, join } from 'node:path';
import { controlSocket } from '../../infra/paths.ts';

export type KfRequest = {
  query?: Record<string, string>;
  data?: object;
  file?: string;
  out?: string;
};

export class KfClientError extends Error {
  constructor(readonly details: { error?: string; errcode?: number }) {
    super(details.error ?? `WeChat KF API error ${details.errcode}`);
  }
}

/** Local scripts receive this client, never the application's access token. */
export function kfClient(socket = process.env.OMP_SA_UI_STATE ? join(process.env.OMP_SA_UI_STATE, 'control.sock') : controlSocket) {
  async function request(method: 'GET' | 'POST', path: string, options: KfRequest = {}) {
    if (!/^[a-z0-9_]+(?:\/[a-z0-9_]+)*$/.test(path)) throw new KfClientError({ error: 'Use an API path such as kf/sync_msg' });
    const url = new URL(`http://localhost/kf/${path}`);
    if (options.query) url.search = new URLSearchParams(options.query).toString();
    let body: FormData | string | undefined;
    if (options.file) {
      if (options.data || method !== 'POST' || path !== 'media/upload') throw new KfClientError({ error: 'Use --file with POST media/upload' });
      body = new FormData();
      body.set('media', Bun.file(options.file), basename(options.file));
    } else if (method === 'POST') body = JSON.stringify(options.data ?? {});
    else if (options.data) throw new KfClientError({ error: 'GET accepts --query, not --data' });
    const response = await fetch(url, { unix: socket, method, body, redirect: 'error', timeout: false,
      headers: typeof body === 'string' ? { 'Content-Type': 'application/json' } : undefined });
    if (!response.ok) {
      const details = await response.json().catch(() => ({ error: `KF request failed (HTTP ${response.status})` }));
      throw new KfClientError(details);
    }
    if (!options.out) {
      if (response.headers.get('content-type')?.startsWith('application/octet-stream')) {
        await response.body?.cancel();
        throw new KfClientError({ error: 'Specify --out FILE to save binary media' });
      }
      return response.json();
    }
    const file = await open(options.out, 'wx', 0o600);
    try {
      if (!response.body) throw new Error('Empty response');
      await file.writeFile(response.body);
      return { path: options.out, bytes: (await file.stat()).size };
    } catch (error) {
      await unlink(options.out);
      throw error;
    } finally { await file.close(); }
  }
  return { request, info: () => request('GET', 'info') };
}
