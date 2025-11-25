export type TaskMethod = (...args:any[]) => Promise<unknown>

export type QueueTask = {
  id: number;
  name: string;
  status: string;
  method: TaskMethod;
  validator?: () => Promise<boolean> | boolean;
  attempts: number;
  maxAttempts: number;
  requiresNetwork: boolean;
  backoffBaseMs: number;
  nextRetryAt?: number;
  persistedId?: number;
};

export type QueueConfig = {
    waiting_timeout: number;
    default_backoff_base_ms: number;
    max_queue_size: number;
    overflow_drop_ratio: number;
    loop_sleep_ms: number;
}