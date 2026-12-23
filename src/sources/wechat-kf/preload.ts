import { kfClient } from './client.ts';

Object.assign(globalThis, { kf: kfClient() });
