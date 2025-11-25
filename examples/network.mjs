import TaskQueue from '../dist/index.js';

const queue = new TaskQueue(false, false, {
  waiting_timeout: 0,
  loop_sleep_ms: 50,
});

queue.on('events', (evt) => console.log('[network event]', evt.name, evt.data));

let attempts = 0;
queue.enqueue(
  'flaky-fetch',
  async () => {
    attempts++;
    const url =
      attempts < 3
        ? 'https://httpstat.us/503'
        : 'https://httpstat.us/200';
    console.log(`[network] attempt ${attempts} -> ${url}`);
    const res = await fetch(url);
    if (!res.ok) {
      const err = new Error(`HTTP ${res.status}`);
      // mark as transient network-ish
      // @ts-ignore
      err.response = { status: res.status };
      throw err;
    }
    console.log('[network] success');
  },
  undefined,
  5,
  true,
  500,
);

queue.processQueue();

setTimeout(() => {
  queue.stop();
  console.log('network example finished');
}, 2500);
