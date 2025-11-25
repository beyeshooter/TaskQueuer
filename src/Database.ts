import path from 'path';
import fs from 'fs';

import { open } from 'sqlite';

import { type Database as _Database } from 'sqlite';
import sqlite3 from 'sqlite3';

export type SqliteDb = _Database<sqlite3.Database, sqlite3.Statement>;

const secureDbMode = 0o600;

class Database {
  private writeQueue: Promise<unknown> = Promise.resolve();
  db: SqliteDb | null = null;
  dbWatcher: fs.FSWatcher | null = null;
  databasePath = '.database.sqlite3';
  
  constructor(databasePath?: string) {
    if (databasePath)
      this.databasePath = databasePath;
  }

  applyDbFilePermissions = (databaseFullpath: string): void => {
    try {
      if (!fs.existsSync(databaseFullpath)) return;
      const currentMode = fs.statSync(databaseFullpath).mode & 0o777;
      if (currentMode !== secureDbMode) {
        fs.chmodSync(databaseFullpath, secureDbMode);
        console.info('[db] Database file permissions updated', {
          databaseFullpath,
          mode: secureDbMode.toString(8),
        });
      }
    } catch (error) {
      console.warn('[db] Unable to enforce database file permissions', {
        databaseFullpath,
        error,
      });
    }
  };
  
  handleDatabaseRemoval = async (databaseFullpath: string) => {
    console.error('[db] Database file missing', {
      databaseFullpath,
    });
    if (this.dbWatcher) {
      this.dbWatcher.close();
      this.dbWatcher = null;
    }
    await this.closeDb().catch((err) =>
      console.error('[db] Failed to close after removal', err),
    );
    console.log('database file removed');
  };
  
  ensureDbWatcher = (databaseFullpath: string) => {
    if (this.dbWatcher) return;
    try {
      this.dbWatcher = fs.watch(databaseFullpath, (eventType) => {
        if (eventType === 'rename' && !fs.existsSync(databaseFullpath)) {
          void this.handleDatabaseRemoval(databaseFullpath);
        }
      });
    } catch (error) {
      console.error('[db] Failed to watch database file', error);
    }
  };
  
  getDb = async (): Promise<SqliteDb> => {
    if (!this.db) {
      const fresh = !fs.existsSync(this.databasePath);
  
      this.db = await open({
        filename: this.databasePath,
        driver: sqlite3.Database,
      });
  
      this.applyDbFilePermissions(this.databasePath);
  
      // console.log('Database Connected', databaseFullpath, fs.existsSync(databaseFullpath))
  
      // if (fresh) {
      //   console.info('Database Tables Created.');
      // }
  
      await this.db.exec(`
        CREATE TABLE IF NOT EXISTS task_queue (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          name TEXT NOT NULL,
          method TEXT NOT NULL,
          status TEXT CHECK(status IN ('pending','inprogress','waiting-retry','failed','completed','skipped')) NOT NULL DEFAULT 'pending',
          attempts INTEGER NOT NULL DEFAULT 0,
          max_attempts INTEGER NOT NULL DEFAULT 3,
          requires_network INTEGER NOT NULL DEFAULT 1,
          backoff_base_ms INTEGER NOT NULL DEFAULT 2000,
          next_retry_at INTEGER,
          metadata_path TEXT,
          created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
          updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
      `);
  
      this.ensureDbWatcher(this.databasePath);
    }
  
    return this.db;
  }
  
  closeDb = async (): Promise<void> => {
    try {
      await this.writeQueue.catch(() => undefined);
    } catch {}
  
    if (this.db) {
      await this.db.close();
      this.db = null;
    }
    if (this.dbWatcher) {
      this.dbWatcher.close();
      this.dbWatcher = null;
    }
  }
  
  runInTransaction = async <T>(
    dbInstance: SqliteDb,
    handler: () => Promise<T>,
  ): Promise<T> => {
    await dbInstance.exec('BEGIN TRANSACTION');
  
    try {
      const result = await handler();
      await dbInstance.exec('COMMIT');
      return result;
    } catch (error) {
      try {
        await dbInstance.exec('ROLLBACK');
      } catch (rollbackError) {
        console.error('Rollback failed', rollbackError);
      }
      throw error;
    }
  };
  
  isSqliteMisuseError = (error: unknown): boolean | undefined => {
    if (!error || typeof error !== 'object') return false;
    const code = (error as { code?: string }).code;
    const message = (error as { message?: string }).message;
    return code === 'SQLITE_MISUSE' || message?.includes('SQLITE_MISUSE');
  };
  
  executeDbWrite = async <T>(
    handler: (database: SqliteDb) => Promise<T>,
  ): Promise<T> => {
    const runTask = async (attempt: number): Promise<T> => {
      try {
        const dbInstance = await this.getDb();
        return await this.runInTransaction(dbInstance, () => handler(dbInstance));
      } catch (error) {
        if (this.isSqliteMisuseError(error) && attempt === 0) {
          console.warn('[db] sqlite misuse detected during write, reopening handle');
          this.db = null;
          return runTask(attempt + 1);
        }
        throw error;
      }
    };
  
    const job = this.writeQueue.then(() => runTask(0));
  
    this.writeQueue = job.catch(() => undefined);
  
    return job;
  };

}


export default Database;
