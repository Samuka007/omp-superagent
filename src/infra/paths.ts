import { join, resolve } from 'node:path';

export const frameworkRoot = resolve(import.meta.dir, '../..');
export const workspaceRoot = resolve(frameworkRoot, process.env.OMP_SA_WORKSPACE || '.');
export const stateDir = join(workspaceRoot, '.state');
export const controlSocket = join(stateDir, 'control.sock');
