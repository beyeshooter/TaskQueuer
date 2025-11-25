import crypto from 'crypto';
import fs from 'fs';
import path from 'path';
import os from 'os';

import type { TaskMethod } from './Types';

const KEY_BYTES = 32;
const IV_BYTES = 12;
const AUTH_TAG_BYTES = 16;
const KEY_FILENAME = 'queue-descriptor.key';

let cachedKey: Buffer | null = null;
let loggedKeyPathError = false;
let loggedKeyFallback = false;

class TaskEncryption {
  private _descriptorKeyPath?: string;
  private _encrypt: boolean = false;

  constructor(descriptorKeyPath?: string, encrypt = false) {
    this._descriptorKeyPath = descriptorKeyPath;
    this._encrypt = encrypt;
  }

  resolveKeyPath = (): string => {
    if (this._descriptorKeyPath) {
      return this._descriptorKeyPath;
    }
    try {
      return path.join('./', KEY_FILENAME);
    } catch (error) {
      if (!loggedKeyPathError) {
        loggedKeyPathError = true;
        console.warn('[task-queue] Failed to resolve user data path for key', error);
      }
    }
    return path.join(os.tmpdir(), KEY_FILENAME);
  };
  
  readKeyFromDisk = (filePath: string): Buffer | null => {
    try {
      if (!fs.existsSync(filePath)) return null;
      const raw = fs.readFileSync(filePath, 'utf8').trim();
      if (!raw) return null;
      const decoded = Buffer.from(raw, 'base64');
      if (decoded.length !== KEY_BYTES) return null;
      return decoded;
    } catch (error) {
      console.warn('[task-queue] Failed to read descriptor key', error);
      return null;
    }
  };
  
  writeKeyToDisk = (filePath: string, key: Buffer): void => {
    try {
      fs.mkdirSync(path.dirname(filePath), { recursive: true });
      fs.writeFileSync(filePath, key.toString('base64'), { mode: 0o600 });
    } catch (error) {
      console.warn('[task-queue] Failed to persist descriptor key', error);
    }
  };
  
  getKey = (): Buffer | null => {
    if (cachedKey) return cachedKey;
  
    const keyPath = this.resolveKeyPath();
    const existing = this.readKeyFromDisk(keyPath);
    if (existing) {
      cachedKey = existing;
      return cachedKey;
    }
  
    try {
      const generated = crypto.randomBytes(KEY_BYTES);
      this.writeKeyToDisk(keyPath, generated);
      cachedKey = generated;
      return cachedKey;
    } catch (error) {
      console.error('[task-queue] Unable to generate descriptor key', error);
      return null;
    }
  };
  
  encryptPayload = (raw: string): string => {
    const key = this.getKey();
    if (!key) {
      if (!loggedKeyFallback) {
        loggedKeyFallback = true;
        console.warn('[task-queue] Missing key, falling back to plaintext');
      }
      return raw;
    }
    const iv = crypto.randomBytes(IV_BYTES);
    const cipher = crypto.createCipheriv('aes-256-gcm', key, iv);
    const ciphertext = Buffer.concat([cipher.update(raw, 'utf8'), cipher.final()]);
    const authTag = cipher.getAuthTag();
    return `enc:${Buffer.concat([iv, authTag, ciphertext]).toString('base64')}`;
  };
  
  decryptPayload = (payload: string): string | null => {
    if (!payload.startsWith('enc:')) return payload;
  
    const encoded = payload.slice(4);
    const buffer = Buffer.from(encoded, 'base64');
    const key = this.getKey();
    if (!key) return null;
    if (buffer.length < IV_BYTES + AUTH_TAG_BYTES + 1) return null;
    const iv = buffer.subarray(0, IV_BYTES);
    const authTag = buffer.subarray(IV_BYTES, IV_BYTES + AUTH_TAG_BYTES);
    const ciphertext = buffer.subarray(IV_BYTES + AUTH_TAG_BYTES);
    try {
      const decipher = crypto.createDecipheriv('aes-256-gcm', key, iv);
      decipher.setAuthTag(authTag);
      const decrypted = Buffer.concat([
        decipher.update(ciphertext),
        decipher.final(),
      ]);
      return decrypted.toString('utf8');
    } catch (error) {
      console.error('[task-queue] Failed to decrypt payload', error);
      return null;
    }
  };
  
  serialize = (method: TaskMethod): string => {
    if (typeof method !== 'function') {
      throw new Error('Task method must be a function');
    }
    const serialized = method.toString();
    return this._encrypt ? this.encryptPayload(serialized) : serialized;
  };
  
  deserialize = (
    raw: string,
  ): TaskMethod | null => {
    const normalized = raw.startsWith('enc:')
      ? this.decryptPayload(raw)
      : raw;
    if (!normalized) return null;
    try {
      const task = eval('(' + normalized + ')');
      if (typeof task !== 'function') {
        throw new Error('Deserialized payload is not a function');
      }
      return task as TaskMethod;
    } catch (error) {
      console.error('[task-queue] Failed to parse task', error);
      return null;
    }
  };

}

export default TaskEncryption;
