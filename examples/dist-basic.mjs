import TaskQueue from '../dist/index.js';

const queue = new TaskQueue(
  false, // do not persist for this demo
  false, // do not encrypt for this demo
  {
    waiting_timeout: 0,          // process immediately
    default_backoff_base_ms: 250, // faster backoff for the demo
    max_queue_size: 1000,
    overflow_drop_ratio: 0.5,
    loop_sleep_ms: 50,
  },
);

queue.on('events', (evt) => {
  console.log(`[event] ${evt.name}`, evt.data);
});

// 1) Simple successful task
queue.enqueue('hello', async () => {
  console.log('Hello from dist build!');
});

// 2) Validator skip example
queue.enqueue(
  'validator-skip',
  async () => {
    console.log('You should not see this log');
  },
  () => false,
);

// 3) Transient network-style retry (simulated ETIMEDOUT)
let timedOut = false;
queue.enqueue(
  'simulated-network-retry',
  async () => {
    if (!timedOut) {
      timedOut = true;
      const err = new Error('Simulated timeout');
      // Tag as a transient network error so TaskQueue retries
      // eslint-disable-next-line @typescript-eslint/ban-ts-comment
      // @ts-ignore
      err.code = 'ETIMEDOUT';
      throw err;
    }
    console.log('Recovered after simulated timeout');
  },
  undefined,
  3,
  true, // requiresNetwork -> retry on transient network codes
  250,  // backoff base ms
);

queue.processQueue();

// Stop after a short window for the demo
setTimeout(() => {
  queue.stop();
  console.log('Example finished.');
}, 1500);
