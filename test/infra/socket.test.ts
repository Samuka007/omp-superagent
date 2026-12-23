import { expect, test } from 'bun:test';
import { existsSync, lstatSync, mkdtempSync, readFileSync, readlinkSync, renameSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { prepareSocket } from '../../src/infra/socket.ts';

async function withSocketPath(run: (path: string) => Promise<void>) {
  const root = mkdtempSync(join(tmpdir(), 'sa-'));
  try {
    await run(join(root, 'control.sock'));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

function serve(unix: string, body: string) {
  return Bun.serve({ unix, fetch: () => new Response(body) });
}

test('preparing a missing socket leaves the path absent', () => withSocketPath(async path => {
  await prepareSocket(path);
  expect(existsSync(path)).toBe(false);
}));

test('a stale Unix socket path can be bound again', () => withSocketPath(async path => {
  const previousPath = `${path}.old`;
  const previous = serve(previousPath, 'previous');
  try {
    // Move the socket so stopping the server does not remove the stale endpoint.
    renameSync(previousPath, path);
  } finally {
    await previous.stop(true);
  }
  expect(lstatSync(path).isSocket()).toBe(true);

  await prepareSocket(path);
  const replacement = serve(path, 'replacement');
  try {
    const response = await fetch('http://localhost/', { unix: path });
    expect(await response.text()).toBe('replacement');
  } finally {
    await replacement.stop(true);
  }
}));

test('rejecting a second startup leaves the live Unix server reachable', () => withSocketPath(async path => {
  await prepareSocket(path);
  const server = serve(path, 'original');
  try {
    await expect(prepareSocket(path)).rejects.toThrow();
    const response = await fetch('http://localhost/', { unix: path });
    expect(await response.text()).toBe('original');
  } finally {
    await server.stop(true);
  }
}));

test('rejecting a regular file preserves it', () => withSocketPath(async path => {
  writeFileSync(path, 'keep me');
  await expect(prepareSocket(path)).rejects.toThrow();
  expect(lstatSync(path).isFile()).toBe(true);
  expect(readFileSync(path, 'utf8')).toBe('keep me');
}));

test('rejecting a dangling symlink preserves it', () => withSocketPath(async path => {
  symlinkSync('missing.sock', path);
  await expect(prepareSocket(path)).rejects.toThrow();
  expect(readlinkSync(path)).toBe('missing.sock');
}));