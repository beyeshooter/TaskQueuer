import TaskQueue from '../dist/index.js';

const sortNewestFirst = (a, b) => b.id - a.id;

const queue = new TaskQueue(false, false, {
  waiting_timeout: 0,
  loop_sleep_ms: 50,
}, undefined, undefined, sortNewestFirst);

queue.on('events', (evt) => console.log('[sort event]', evt.name, evt.data));

queue.enqueue('task-1', async () => console.log('ran task-1'));
queue.enqueue('task-2', async () => console.log('ran task-2'));
queue.enqueue('task-3', async () => console.log('ran task-3'));

queue.processQueue();

setTimeout(() => {
  queue.stop();
  console.log('custom sort example finished');
}, 1000);
