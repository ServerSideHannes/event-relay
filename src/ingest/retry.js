// Keeps browser events that could not be sent in localStorage and sends them again later. The relay
// stores a browser event's own timestamp and messageId, so a late or repeated send is harmless.
const relayFetch = (() => {
  const PREFIX = 'event-relay:';
  const MAX_CHARS = 1_000_000;
  const MAX_AGE = 7 * 24 * 60 * 60 * 1000;
  const MIN_DELAY = 5_000;
  const MAX_DELAY = 5 * 60 * 1000;
  let delay = MIN_DELAY;
  let timer;
  let running = false;

  // One key per event, oldest first, so that tabs never overwrite each other's events.
  const keys = () => {
    try {
      return Object.keys(localStorage).filter(key => key.startsWith(PREFIX)).sort();
    } catch {
      return [];
    }
  };
  const retryable = ({ status }) => status >= 500 || status === 429 || status === 408;

  const length = key => localStorage.getItem(key)?.length ?? 0;

  const save = (url, { headers, body }) => {
    const value = JSON.stringify({ url, headers, body });
    const saved = keys();
    let size = saved.reduce((sum, key) => sum + length(key), value.length);
    while (size > MAX_CHARS && saved.length) {
      const oldest = saved.shift();
      size -= length(oldest);
      localStorage.removeItem(oldest);
    }
    const key = `${PREFIX}${Date.now()}:${Math.random().toString(36).slice(2)}`;
    if (size <= MAX_CHARS) localStorage.setItem(key, value);
  };

  const flush = async () => {
    for (const key of keys()) {
      const { url, headers, body } = JSON.parse(localStorage.getItem(key));
      if (Date.now() - Number(key.split(':')[1]) < MAX_AGE) {
        const signal = AbortSignal.timeout(30_000);
        const response = await globalThis.fetch(url, { method: 'POST', headers, body, signal });
        if (retryable(response)) return false;
      }
      localStorage.removeItem(key);
    }
    return true;
  };

  const run = async () => {
    let sent = false;
    running = true;
    try {
      const locks = globalThis.navigator?.locks;
      sent = locks
        ? await locks.request(PREFIX, { ifAvailable: true }, lock => (lock ? flush() : false))
        : await flush();
    } catch {}
    running = false;
    timer = undefined;
    delay = sent ? MIN_DELAY : Math.min(delay * 2, MAX_DELAY);
    schedule();
  };
  const schedule = () => {
    if (keys().length) timer ??= setTimeout(run, delay * (0.5 + Math.random()));
  };

  const keep = (url, init) => {
    try {
      save(url, init);
    } catch {}
    schedule();
  };

  globalThis.addEventListener?.('online', () => {
    if (running) return;
    clearTimeout(timer);
    timer = undefined;
    delay = MIN_DELAY;
    schedule();
  });
  schedule();

  return async (url, init) => {
    let response;
    try {
      response = await globalThis.fetch(url, init);
    } catch (error) {
      keep(url, init);
      throw error;
    }
    if (retryable(response)) keep(url, init);
    return response;
  };
})();
