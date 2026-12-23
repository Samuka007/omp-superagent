import { lstatSync, mkdirSync, unlinkSync } from 'node:fs';
import { connect } from 'node:net';

export function ensurePrivateDir(dir: string) {
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const stat = lstatSync(dir);
  if (!stat.isDirectory() || (stat.mode & 0o077) !== 0) throw new Error(`Not a private directory: ${dir}`);
}

function socketStat(path: string) {
  const stat = lstatSync(path, { bigint: true, throwIfNoEntry: false });
  if (stat && !stat.isSocket()) throw new Error(`Not a Unix socket: ${path}`);
  return stat;
}

function probeListener(path: string): Promise<void> {
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  const probe = connect(path);
  probe.once('connect', () => {
    probe.destroy();
    reject(new Error(`Unix socket is already in use: ${path}`));
  });
  probe.once('error', (error: NodeJS.ErrnoException) => {
    probe.destroy();
    if (error.code === 'ECONNREFUSED' || error.code === 'ENOENT') resolve();
    else reject(error);
  });
  return promise;
}

export async function prepareSocket(path: string): Promise<void> {
  const original = socketStat(path);
  if (!original) return;
  await probeListener(path);
  const current = socketStat(path);
  if (!current) return;
  if (current.dev !== original.dev || current.ino !== original.ino || current.ctimeNs !== original.ctimeNs) {
    throw new Error(`Unix socket changed during startup: ${path}`);
  }
  unlinkSync(path);
}
