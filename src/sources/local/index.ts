import type { Provider } from '../registry.ts';

const local: Provider = ({ emit }) => (text, thread) => {
  const id = crypto.randomUUID();
  return emit({ id, thread: thread ?? id, sender: 'local', text });
};

export default local;
