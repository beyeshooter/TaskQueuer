import TaskQueue from '../dist/index.js';

const queue = new TaskQueue(false, false, {
  waiting_timeout: 0,
  loop_sleep_ms: 50,
});

queue.on('events', (evt) => console.log('[basic event]', evt.name, evt.data));

queue.enqueue('hello', async () => {
  console.log('Hello from the basic example');
});

queue.enqueue(
  'validator-skip',
  async () => {
    console.log('This should not run');
  },
  () => false,
);

queue.processQueue();

setTimeout(() => {
  queue.stop();
  console.log('basic example finished');
}, 1000);
