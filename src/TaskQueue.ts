import Database from './Database';
import type { QueueConfig, QueueTask, TaskMethod } from './Types';
import { SkipTaskError } from './Errors';
import TaskEncryption from './TaskEncryption';
import EventEmitter from 'events';

const WAITING_TIMEOUT = 2;
const DEFAULT_BACKOFF_BASE_MS = 60_000;
const MAX_QUEUE_SIZE = 50_000;
const OVERFLOW_DROP_RATIO = 0.5;
const LOOP_SLEEP_MS = 500;

class TaskQueue extends EventEmitter {
  private id: number;
  private queue: QueueTask[];
  private persist: boolean;
  private sortFunc: ((a: QueueTask, b: QueueTask) => number) | null;
  private isProcessing: boolean;
  private sorted: boolean;
  private encrypt: boolean;
  private config: QueueConfig;

  private timeoutId: ReturnType<typeof setTimeout> | undefined;
  private process: boolean;
  private pauseReasons: Set<string>;
  private hydrationPromise: Promise<void> | null;
  private retried: number;
  private database: Database;
  private taskEncryption: TaskEncryption;

  constructor(persist = false, encrypt = false, config?:QueueConfig, databasePath?: string, KeyFilePath?: string, sortFunc?:((a: QueueTask, b: QueueTask) => number) | null) {
    super();

    this.id = 1;
    this.queue = [];

    this.persist = persist;
    this.sortFunc = sortFunc || null;
    this.encrypt = encrypt;
    if(config) {
      this.config = config;
    }else{
      this.config = {
        waiting_timeout: WAITING_TIMEOUT,
        default_backoff_base_ms: DEFAULT_BACKOFF_BASE_MS,
        max_queue_size: MAX_QUEUE_SIZE,
        overflow_drop_ratio: OVERFLOW_DROP_RATIO,
        loop_sleep_ms: LOOP_SLEEP_MS
      }
    }
    
    this.isProcessing = false;
    this.sorted = false;
    this.process = false;
    this.pauseReasons = new Set();
    this.hydrationPromise = null;
    this.retried = 0;


    this.database = new Database(databasePath);
    this.taskEncryption = new TaskEncryption(KeyFilePath, this.encrypt);
  }

  async enqueue(
    name: string,
    method: TaskMethod,
    validator?: () => Promise<boolean> | boolean,
    maxAttempts = 3,
    requiresNetwork = true,
    backoffBaseMs = this.config.default_backoff_base_ms,
  ): Promise<void> {

    this.process = false;

    const persistedId = this.persist
      ? await this.persistTask(name, method, maxAttempts, requiresNetwork, backoffBaseMs)
      : undefined;

    const taskObject: QueueTask = {
      id: this.id,
      name: name,
      status: 'pending',
      method,
      validator,
      persistedId,
      attempts: 0,
      maxAttempts,
      requiresNetwork,
      backoffBaseMs,
    };

    if (this.queue.length >= this.config.max_queue_size) {
      this.trimQueue();
    }

    this.queue.push(taskObject);
    this.id++;
    this.sorted = false;
    this.resetTimeout(() => {
      this.process = true;
    });

    this.emit("events", {
      name: "enqueue",
      data: {
        name: taskObject.name,
        queueDepth: this.queue.length,
      }
    });
  }

  async processQueue(): Promise<void> {
    if (this.isProcessing) {
      return;
    }

    await this.ensureHydrated();

    this.isProcessing = true;

    while (this.isProcessing) {
      if (this.queue.length > 0) {
        const offlinePaused = this.pauseReasons.has('offline');
        const runnableIndex = this.findRunnableTaskIndex(offlinePaused);
        if (
          this.process &&
          (this.pauseReasons.size === 0 ||
            (offlinePaused && runnableIndex !== -1))
        ) {

          if (this.sortFunc) {
            if (!this.sorted) {
              this.queue.sort(this.sortFunc);
  
              this.sorted = true;
            }
          }

          const queueIndex = runnableIndex === -1 ? 0 : runnableIndex;
          const taskObject = this.queue[queueIndex];
          const { id, name, status, method, validator } = taskObject;

          this.emit("events", {
            name: "ready",
            data: {
              id,
              name,
              status,
              attempts: taskObject.attempts,
            }
          });

          try {
            if (validator) {
              let proceed = false;
              try {
                const res = validator();
                proceed = res instanceof Promise ? await res : res;
              } catch (err) {
                console.error(`Validator error for task ${id} | ${name}`, err);
                proceed = false;
              }

              if (!proceed) {
                taskObject.status = 'skipped';

                if (this.persist) {
                  await this.deletePersistedTask(taskObject);
                }
                this.queue.splice(queueIndex, 1);

                this.emit("events", {
                  name: "skipped",
                  data: {
                    id,
                    name,
                    reason: 'validator',
                  }
                });

                continue;
              }
            }

            taskObject.status = 'inprogress';
            if (this.persist) {
              await this.markPersistedTask(taskObject, {
                status: 'inprogress',
                attempts: taskObject.attempts,
              });
            }

            this.emit("events", {
              name: "start",
              data: {
                id,
                name,
                attempts: taskObject.attempts,
              }
            });

            await method();

            taskObject.status = 'completed';
            if (this.persist) {
              await this.deletePersistedTask(taskObject);
            }
            this.queue.splice(queueIndex, 1);

            this.emit("events", {
              name: "completed",
              data: {
                id,
                name,
                attempts: taskObject.attempts,
              }
            });

          } catch (error_) {
            const error: any = error_;
            taskObject.attempts = (taskObject.attempts || 0) + 1;

            if (error instanceof SkipTaskError) {
              taskObject.status = 'skipped';
              if(this.persist) {
                await this.deletePersistedTask(taskObject);
              }
              this.queue.splice(queueIndex, 1);

              this.emit("events", {
                name: "skipped",
                data: {
                  id,
                  name,
                  reason: error.message ?? 'skip-task-error',
                }
              });

              continue;
            }

            const exceeded =
              taskObject.attempts >= (taskObject.maxAttempts ?? 3);

            const transientNetwork = this.isTransientNetworkError(error);

            if (exceeded ||
              (!transientNetwork && taskObject.requiresNetwork)
            ) {
              taskObject.status = 'failed';
              if(this.persist) {
                await this.deletePersistedTask(taskObject);
              }
              this.queue.splice(queueIndex, 1);

              this.emit("events", {
                name: "failed",
                data: {
                  id,
                  name,
                  attempts: taskObject.attempts,
                  error: error?.message ?? error,
                }
              });

            } else if (transientNetwork && taskObject.requiresNetwork) {
              const base = taskObject.backoffBaseMs || this.config.default_backoff_base_ms;
              const backoff = Math.min(
                30000,
                base * Math.pow(2, Math.max(0, taskObject.attempts - 1)),
              );
              const jitter = Math.floor(Math.random() * 500);
              taskObject.nextRetryAt = Date.now() + backoff + jitter;
              taskObject.status = 'waiting-retry';
              if(this.persist) {
                await this.markPersistedTask(taskObject, {
                  status: 'waiting-retry',
                  attempts: taskObject.attempts,
                  nextRetryAt: taskObject.nextRetryAt,
                });
              }
              this.retried++;

              this.emit("events", {
                name: "retry",
                data: {
                  id,
                  name,
                  attempts: taskObject.attempts,
                  nextRetryAt: taskObject.nextRetryAt,
                }
              });
            } else {
              taskObject.status = 'failed';
              if (this.persist) {
                await this.deletePersistedTask(taskObject);
              }
              this.queue.splice(queueIndex, 1);

              this.emit("events", {
                name: "failed",
                data: {
                  id,
                  name,
                  attempts: taskObject.attempts,
                  error: error?.message ?? error,
                }
              });
            }
          }
        }
      }

      await new Promise((resolve) => setTimeout(resolve, this.config.loop_sleep_ms));
    }
  }

  private findRunnableTaskIndex(offlinePaused: boolean): number {
    const now = Date.now();
    for (let i = 0; i < this.queue.length; i++) {
      const t = this.queue[i];
      // Respect backoff windows
      if (t.nextRetryAt && now < t.nextRetryAt) continue;
      // If offline pause is active, only allow tasks that don't require the network
      if (offlinePaused && t.requiresNetwork) continue;
      return i;
    }
    return -1;
  }

  private async persistTask(
    name: string,
    method: () => Promise<unknown>,
    maxAttempts: number,
    requiresNetwork: boolean,
    backoffBaseMs: number): Promise<number> {
 
    const insertResult = await this.database.executeDbWrite((database) =>
      database.run(
        `INSERT INTO task_queue (
          name,
          method,
          status,
          requires_network,
          max_attempts,
          backoff_base_ms
        ) VALUES (?, ?, 'pending', ?, ?, ?)`,
        name,
        this.taskEncryption.serialize(method),
        requiresNetwork ? 1 : 0,
        maxAttempts,
        backoffBaseMs,
      ),
    );

    const persistedId =
      (insertResult as unknown as { lastID?: number }).lastID ??
      (insertResult as any)?.lastID;

    if (typeof persistedId !== 'number') {
      throw new Error('Failed to persist task');
    }

    return persistedId;
  }

  private async loadPersistedTasks(): Promise<void> {
    if (!this.persist) {
      return;
    }
    try {
      const db = await this.database.getDb();
      const rows = await db.all(
        `SELECT id, name, method, status, attempts, max_attempts, requires_network, backoff_base_ms, next_retry_at, metadata_path
         FROM task_queue
         WHERE status IN ('pending','waiting-retry','inprogress')
         ORDER BY id ASC`,
      );

      for (const row of rows) {
        const method = this.taskEncryption.deserialize(row.method);
        if (!method) {
          await this.database.executeDbWrite((database) =>
            database.run('DELETE FROM task_queue WHERE id = ?', row.id),
          );
          continue;
        }

        const taskObject: QueueTask = {
          id: this.id,
          name: row.name,
          status: row.status ?? 'pending',
          method,
          persistedId: row.id,
          attempts: row.attempts ?? 0,
          maxAttempts: row.max_attempts ?? 3,
          requiresNetwork: Boolean(row.requires_network),
          backoffBaseMs: row.backoff_base_ms ?? this.config.default_backoff_base_ms,
          nextRetryAt: row.next_retry_at ?? undefined,
        };

        this.queue.push(taskObject);
        this.id++;
      }

      if (rows.length > 0) {
        this.sorted = false;
        this.process = true;
      }
    } catch (error) {
      console.error('[task-queue] Failed to hydrate persisted tasks', error);
    }
  }

  resumePersistedTasks(): void {
    if (!this.persist) return;
    void this.ensureHydrated();
  }

  private ensureHydrated(): Promise<void> {
    if (!this.persist) {
      if (!this.hydrationPromise) {
        this.hydrationPromise = Promise.resolve();
      }
      return this.hydrationPromise;
    }
    if (!this.hydrationPromise) {
      this.hydrationPromise = (async () => {
        await this.loadPersistedTasks();
      })();
    }

    return this.hydrationPromise;
  }

  private async markPersistedTask(
    task: QueueTask,
    updates: { status?: string; attempts?: number; nextRetryAt?: number },
  ): Promise<void> {
    if (!task.persistedId) return;

    const fields: string[] = [];
    const params: Array<string | number | null> = [];

    if (updates.status) {
      fields.push('status = ?');
      params.push(updates.status);
    }

    if (typeof updates.attempts === 'number') {
      fields.push('attempts = ?');
      params.push(updates.attempts);
    }

    if (updates.nextRetryAt !== undefined) {
      fields.push('next_retry_at = ?');
      params.push(updates.nextRetryAt ?? null);
    }

    if (!fields.length) return;

    fields.push('updated_at = CURRENT_TIMESTAMP');
    const sql = `UPDATE task_queue SET ${fields.join(', ')} WHERE id = ?`;
    params.push(task.persistedId);

    try {
      await this.database.executeDbWrite((database) => database.run(sql, params));
    } catch (error) {
      console.error('[task-queue] Failed to update persisted task', error);
    }
  }

  private async deletePersistedTask(task: QueueTask): Promise<void> {
    if (!task.persistedId) return;

    try {
      await this.database.executeDbWrite((database) =>
        database.run('DELETE FROM task_queue WHERE id = ?', task.persistedId),
      );
    } catch (error) {
      console.error('[task-queue] Failed to delete persisted task', error);
    }
  }

  private isTransientNetworkError(error: any): boolean {
    if (!error) return false;
    // Axios timeout
    if (error.code === 'ECONNABORTED') return true;
    // DNS / network
    if (
      error.code === 'ENOTFOUND' ||
      error.code === 'EAI_AGAIN' ||
      error.code === 'ECONNRESET' ||
      error.code === 'ETIMEDOUT'
    )
      return true;
    // Axios network error (no response)
    if (error.isAxiosError && !error.response) return true;
    // 5xx server errors treated as transient
    const status = error?.response?.status;
    if (typeof status === 'number' && status >= 500 && status < 600)
      return true;
    return false;
  }

  isTaskProcessing(name: string): boolean {
    return this.queue.some((task) => task.name === name);
  }

  isTaskProcessingById(id: number): boolean {
    return this.queue.some((task) => task.id === id);
  }

  isEmpty(): boolean {
    return this.queue.length === 0;
  }

  size(): number {
    return this.queue.length;
  }

  getTasks(): {
    id: number;
    name: string;
    status: string;
    method: () => Promise<unknown>;
  }[] {
    if (!this.isEmpty()) return this.queue;

    return [];
  }

  isQueuePaused(): boolean {
    return this.pauseReasons.size > 0 || !this.process;
  }

  resetTimeout(cb: () => void): void {
    if (this.timeoutId) {
      clearTimeout(this.timeoutId);
    }
    this.timeoutId = setTimeout(() => cb(), 1000 * this.config.waiting_timeout);
  }

  pause(reason: 'offline' | 'manual' = 'manual'): void {
    this.pauseReasons.add(reason);
    this.process = false;
    // broadcast('taskqueue-paused', { reason });
    this.emit("events", {
      name: "paused",
      data: {
        reason
      }
    });
  }

  resume(reason: 'offline' | 'manual' = 'manual'): void {
    if (this.pauseReasons.has(reason)) {
      this.pauseReasons.delete(reason);
    }
    if (this.pauseReasons.size === 0) {
      this.process = true;
    }
    // broadcast('taskqueue-resumed', { reason });
    this.emit("events", {
      name: "resumed",
      data: {
        reason
      }
    });
  }

  stop(): void {
    this.isProcessing = false;
  }

  private trimQueue(): void {
    if (this.queue.length < this.config.max_queue_size) {
      return;
    }
    const dropCount = Math.max(
      1,
      Math.floor(this.config.max_queue_size * this.config.overflow_drop_ratio),
    );
    const removed = this.queue.splice(0, dropCount);
    for (const task of removed) {
      void this.deletePersistedTask(task);
    }
    this.sorted = false;
    console.warn(
      `[task-queue] overflow detected. Dropped ${removed.length} oldest task(s) to keep queue under ${this.config.max_queue_size}.`,
    );

    this.emit("events", {
      name: "resumed",
      data: {
        removed: removed.length,
        remaining: this.queue.length,
        limit: this.config.max_queue_size,
      }
    });
  }
}

export default TaskQueue;
