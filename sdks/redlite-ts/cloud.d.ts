/**
 * Redlite Cloud client - connect to redlite-cloud service.
 */

export class RedliteCloudError extends Error {
  name: 'RedliteCloudError';
}

export interface RedliteCloudOptions {
  /** API key for authentication (or set REDLITE_API_KEY env var) */
  apiKey?: string;
  /** Organization slug (or set REDLITE_ORG env var) */
  org?: string;
  /** Project slug (or set REDLITE_PROJECT env var) */
  project?: string;
  /** Environment slug, defaults to 'dev' (or set REDLITE_ENV env var) */
  environment?: string;
  /** Control plane URL (default: https://api.redlite.cloud) */
  baseUrl?: string;
}

export interface CacheOptions {
  /** Create the cache if it doesn't exist (default: true) */
  create?: boolean;
}

export interface ForkEnvironmentOptions {
  /** Display name for the new environment */
  name?: string;
  /** Optional description */
  description?: string;
}

export interface CacheInfo {
  id: string;
  name: string;
  environment_id: string;
  status: string;
  hydrated: boolean;
  source_cache_id?: string;
}

export interface EnvironmentInfo {
  id: string;
  name: string;
  slug: string;
  project_id: string;
  fork_from_id?: string;
  protected: boolean;
}

/**
 * Client for the redlite-cloud managed service.
 *
 * @example
 * ```typescript
 * const cloud = new RedliteCloud({
 *   apiKey: process.env.REDLITE_API_KEY,
 *   org: 'my-org',
 *   project: 'my-app',
 *   environment: 'dev',
 * });
 *
 * const redis = await cloud.cache('sessions');
 * await redis.set('user:123', 'session_data');
 * ```
 */
export class RedliteCloud {
  static DEFAULT_BASE_URL: string;
  static DEFAULT_ENVIRONMENT: string;

  constructor(options?: RedliteCloudOptions);

  /** Current environment slug */
  environment: string;

  /**
   * Get a Redis-compatible client for a cache.
   *
   * @param name - Cache name/identifier
   * @param options - Cache options
   * @returns Redis-compatible client
   */
  cache<T = any>(name: string, options?: CacheOptions): Promise<T>;

  /**
   * List all caches in the current environment.
   */
  listCaches(): Promise<CacheInfo[]>;

  /**
   * Delete a cache.
   */
  deleteCache(name: string): Promise<boolean>;

  /**
   * Fork an environment with lazy hydration.
   *
   * @param sourceEnvironment - Slug of the environment to fork from
   * @param newSlug - Slug for the new environment
   * @param options - Fork options
   */
  forkEnvironment(
    sourceEnvironment: string,
    newSlug: string,
    options?: ForkEnvironmentOptions
  ): Promise<EnvironmentInfo>;

  /**
   * List all environments in the project.
   */
  listEnvironments(): Promise<EnvironmentInfo[]>;
}

export interface ConnectOptions extends RedliteCloudOptions {
  /** Cache name to connect to (required) */
  cache: string;
}

/**
 * Quick connect to a redlite-cloud cache.
 *
 * @example
 * ```typescript
 * import { connect } from 'redlite/cloud';
 * const redis = await connect({ cache: 'sessions' });
 * await redis.set('key', 'value');
 * ```
 */
export function connect<T = any>(options: ConnectOptions): Promise<T>;
