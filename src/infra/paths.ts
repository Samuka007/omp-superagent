import { join, resolve } from 'node:path';

export const frameworkRoot = resolve(import.meta.dir, '../..');
export const workspaceRoot = resolve(frameworkRoot, '..');
export const stateDir = join(workspaceRoot, '.state');
export const controlSocket = join(stateDir, 'control.sock');
