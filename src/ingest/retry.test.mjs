import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { beforeEach, mock, test } from 'node:test';

const source = readFileSync(new URL('./retry.js', import.meta.url), 'utf8');
const url = 'https://relay.test/api/s/track';
const event = id => ({ method: 'POST', headers: { 'X-Write-Key': 'k' }, body: JSON.stringify({ messageId: id }) });
const load = () => new Function(`${source}; return relayFetch;`)();

let status;
let received;
const saved = () => Object.keys(localStorage).length;
const settle = async ms => {
  for (let i = 0; i < ms / 1000; i++) {
    mock.timers.tick(1000);
    for (let j = 0; j < 40; j++) await Promise.resolve();
  }
};

beforeEach(() => {
  mock.timers.reset();
  mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_800_000_000_000 });
  const methods = {
    getItem(key) { return this[key] ?? null; },
    setItem(key, value) { this[key] = value; },
    removeItem(key) { delete this[key]; },
  };
  globalThis.localStorage = Object.create(methods);
  Object.defineProperty(globalThis, 'navigator', { value: {}, configurable: true });
  received = [];
  status = 200;
  globalThis.fetch = async (_, init) => {
    if (status === 0) throw new TypeError('Failed to fetch');
    if (status < 300) received.push(JSON.parse(init.body).messageId);
    return { status, ok: status < 300 };
  };
});

test('a healthy send stores nothing', async () => {
  assert.equal((await load()(url, event('a'))).status, 200);
  assert.equal(saved(), 0);
  assert.deepEqual(received, ['a']);
});

test('events from an outage survive a reload and arrive once, in order', async () => {
  const send = load();
  status = 0;
  await assert.rejects(send(url, event('a')), /Failed to fetch/);
  mock.timers.tick(1);
  status = 503;
  assert.equal((await send(url, event('b'))).status, 503);
  assert.equal(saved(), 2);
  await settle(3_600_000);
  assert.equal(saved(), 2, 'still down');
  mock.timers.reset();
  mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_800_003_700_000 });
  status = 200;
  load();
  await settle(10_000);
  assert.deepEqual(received, ['a', 'b']);
  assert.equal(saved(), 0);
});

test('a refused event is not kept or retried', async () => {
  const send = load();
  status = 400;
  await send(url, event('a'));
  assert.equal(saved(), 0);
  status = 503;
  await send(url, event('b'));
  status = 401;
  await settle(10_000);
  assert.equal(saved(), 0);
});

test('storage stays bounded, drops the oldest first and forgets events after a week', async () => {
  const send = load();
  status = 503;
  for (let i = 0; i < 12; i++) {
    await send(url, event(`${i}-${'x'.repeat(100_000)}`));
    mock.timers.tick(1);
  }
  const kept = Object.values(localStorage).map(value => JSON.parse(JSON.parse(value).body).messageId.split('-')[0]);
  assert.deepEqual(kept.sort((a, b) => a - b), ['3', '4', '5', '6', '7', '8', '9', '10', '11']);
  mock.timers.reset();
  mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_800_000_000_000 + 8 * 86_400_000 });
  status = 200;
  load();
  await settle(10_000);
  assert.equal(saved(), 0);
  assert.deepEqual(received, []);
});

test('blocked storage does not break sending', async () => {
  Object.defineProperty(globalThis, 'localStorage', { get() { throw new Error('denied'); }, configurable: true });
  try {
    const send = load();
    status = 503;
    assert.equal((await send(url, event('a'))).status, 503);
  } finally {
    Object.defineProperty(globalThis, 'localStorage', { value: undefined, writable: true, configurable: true });
  }
});
