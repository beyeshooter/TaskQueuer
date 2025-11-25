import TaskQueue from '../dist/index.js';

// Uses a dedicated DB/key inside examples/ so it doesn't conflict with user data.
const queue = new TaskQueue(
  true,
  true,
  {
    waiting_timeout: 0,
    loop_sleep_ms: 50,
  },
  './examples/.queue.sqlite3',
  './examples/queue-descriptor.key',
);

queue.on('events', (evt) => console.log('[persist event]', evt.name, evt.data));

queue.enqueue('persisted-task', async () => {
  console.log('Persisted task ran');
});

queue.enqueue(
  'persisted-flaky',
  async () => {
    throw new Error('force a retry to show persisted state');
  },
  undefined,
  2,
  false,
  200,
);

queue.processQueue();

setTimeout(() => {
  queue.stop();
  console.log('persistence example finished. Re-run to see pending tasks resume.');
}, 1200);
