/**
 * Redlite Cloud client - connect to redlite-cloud service.
 *
 * This module provides integration with the redlite-cloud managed service,
 * handling API authentication, project/environment selection, and automatic
 * cache creation.
 *
 * @example Basic usage
 * ```javascript
 * const { RedliteCloud } = require('redlite/cloud');
 *
 * const cloud = new RedliteCloud({
 *   apiKey: process.env.REDLITE_API_KEY,
 *   org: 'my-org',
 *   project: 'my-app',
 * });
 *
 * const redis = await cloud.cache('sessions');
 * await redis.set('user:123', 'session_data');
 * ```
 *
 * @example Environment-aware usage
 * ```javascript
 * const cloud = new RedliteCloud({
 *   apiKey: process.env.REDLITE_API_KEY,
 *   org: 'my-org',
 *   project: 'my-app',
 *   environment: process.env.REDLITE_ENV ?? 'dev',
 * });
 * ```
 *
 * @example Using only environment variables
 * ```javascript
 * // Set env vars:
 * // REDLITE_API_KEY=rl_...
 * // REDLITE_ORG=my-org
 * // REDLITE_PROJECT=my-app
 * // REDLITE_ENV=dev
 *
 * const cloud = new RedliteCloud();
 * const redis = await cloud.cache('sessions');
 * ```
 */

class RedliteCloudError extends Error {
  constructor(message) {
    super(message);
    this.name = 'RedliteCloudError';
  }
}

class RedliteCloud {
  static DEFAULT_BASE_URL = 'https://api.redlite.cloud';
  static DEFAULT_ENVIRONMENT = 'dev';

  /**
   * Create a new RedliteCloud client.
   *
   * @param {Object} options - Configuration options
   * @param {string} [options.apiKey] - API key (or set REDLITE_API_KEY env var)
   * @param {string} [options.org] - Organization slug (or set REDLITE_ORG env var)
   * @param {string} [options.project] - Project slug (or set REDLITE_PROJECT env var)
   * @param {string} [options.environment] - Environment slug, defaults to 'dev' (or set REDLITE_ENV env var)
   * @param {string} [options.baseUrl] - Control plane URL (default: https://api.redlite.cloud)
   */
  constructor(options = {}) {
    this._apiKey = options.apiKey || process.env.REDLITE_API_KEY;
    if (!this._apiKey) {
      throw new RedliteCloudError(
        'API key required. Set apiKey option or REDLITE_API_KEY env var.'
      );
    }

    this._org = options.org || process.env.REDLITE_ORG;
    if (!this._org) {
      throw new RedliteCloudError(
        'Organization required. Set org option or REDLITE_ORG env var.'
      );
    }

    this._project = options.project || process.env.REDLITE_PROJECT;
    if (!this._project) {
      throw new RedliteCloudError(
        'Project required. Set project option or REDLITE_PROJECT env var.'
      );
    }

    this._environment =
      options.environment ||
      process.env.REDLITE_ENV ||
      RedliteCloud.DEFAULT_ENVIRONMENT;

    this._baseUrl =
      options.baseUrl ||
      process.env.REDLITE_BASE_URL ||
      RedliteCloud.DEFAULT_BASE_URL;

    // Cache connection info
    this._cacheClients = new Map();
  }

  /**
   * Current environment slug
   * @type {string}
   */
  get environment() {
    return this._environment;
  }

  /**
   * Switch to a different environment
   * @param {string} value - New environment slug
   */
  set environment(value) {
    this._environment = value;
    // Clear cached connections
    this._cacheClients.clear();
  }

  _getHeaders() {
    return {
      Authorization: `Bearer ${this._apiKey}`,
      'Content-Type': 'application/json',
    };
  }

  _apiPath(...parts) {
    let base = `/api/v1/orgs/${this._org}/projects/${this._project}`;
    base += `/environments/${this._environment}`;
    if (parts.length > 0) {
      base += '/' + parts.join('/');
    }
    return base;
  }

  async _request(method, path, body = null) {
    const url = new URL(path, this._baseUrl).toString();

    const options = {
      method,
      headers: this._getHeaders(),
    };

    if (body) {
      options.body = JSON.stringify(body);
    }

    const response = await fetch(url, options);

    if (!response.ok) {
      let message;
      try {
        const error = await response.json();
        message = error.error || response.statusText;
      } catch {
        message = response.statusText;
      }
      throw new RedliteCloudError(`API error ${response.status}: ${message}`);
    }

    return response.json();
  }

  /**
   * Get a Redis-compatible client for a cache.
   *
   * @param {string} name - Cache name/identifier (e.g., "user-sessions", "workspace-123")
   * @param {Object} [options] - Options
   * @param {boolean} [options.create=true] - Create the cache if it doesn't exist
   * @returns {Promise<import('ioredis').Redis>} Redis-compatible client
   *
   * @example
   * ```javascript
   * const sessions = await cloud.cache('sessions');
   * await sessions.set('user:123', 'data');
   * ```
   */
  async cache(name, options = { create: true }) {
    const cacheKey = `${this._environment}:${name}`;

    // Return cached client if available
    if (this._cacheClients.has(cacheKey)) {
      return this._cacheClients.get(cacheKey);
    }

    // Get or create the cache
    let cacheInfo;
    if (options.create) {
      try {
        cacheInfo = await this._getOrCreateCache(name);
      } catch (e) {
        // If creation fails, try just getting
        cacheInfo = await this._getCache(name);
      }
    } else {
      cacheInfo = await this._getCache(name);
    }

    // Get a connection token
    const tokenInfo = await this._getCacheToken(cacheInfo.id);

    // Create Redis client
    const client = await this._createRedisClient(tokenInfo.url, tokenInfo.token);

    // Cache for reuse
    this._cacheClients.set(cacheKey, client);

    return client;
  }

  async _getCache(name) {
    const path = this._apiPath('caches', name);
    return this._request('GET', path);
  }

  async _getOrCreateCache(name) {
    const path = this._apiPath('caches');
    return this._request('POST', path, { name, id: name });
  }

  async _getCacheToken(cacheId) {
    const path = this._apiPath('caches', cacheId, 'token');
    return this._request('POST', path);
  }

  async _createRedisClient(url, token) {
    // Try ioredis first, then redis
    let Redis;
    try {
      Redis = require('ioredis');
    } catch {
      try {
        const redis = require('redis');
        // node-redis has different API
        const client = redis.createClient({
          url,
          password: token,
        });
        await client.connect();
        return client;
      } catch {
        throw new RedliteCloudError(
          'Cloud mode requires ioredis or redis package. Install with: npm install ioredis'
        );
      }
    }

    // ioredis
    return new Redis(url, { password: token });
  }

  /**
   * List all caches in the current environment.
   * @returns {Promise<Array>} List of cache objects
   */
  async listCaches() {
    const path = this._apiPath('caches');
    const result = await this._request('GET', path);
    return result.caches || [];
  }

  /**
   * Delete a cache.
   * @param {string} name - Cache name
   * @returns {Promise<boolean>} True if deleted
   */
  async deleteCache(name) {
    const path = this._apiPath('caches', name);
    await this._request('DELETE', path);

    // Clear from local cache
    const cacheKey = `${this._environment}:${name}`;
    this._cacheClients.delete(cacheKey);

    return true;
  }

  /**
   * Fork an environment, creating a copy with lazy hydration.
   *
   * Forked caches start unhydrated and are populated on first access
   * using copy-on-read from the source environment.
   *
   * @param {string} sourceEnvironment - Slug of the environment to fork from
   * @param {string} newSlug - Slug for the new environment
   * @param {Object} [options] - Options
   * @param {string} [options.name] - Display name for the new environment
   * @param {string} [options.description] - Optional description
   * @returns {Promise<Object>} Info about the newly created environment
   *
   * @example
   * ```javascript
   * // Fork production to debug an issue
   * await cloud.forkEnvironment('prod', 'debug-issue-123');
   * cloud.environment = 'debug-issue-123';
   * // Now reads will hydrate from prod on first access
   * ```
   */
  async forkEnvironment(sourceEnvironment, newSlug, options = {}) {
    const path = `/api/v1/orgs/${this._org}/projects/${this._project}/environments/${sourceEnvironment}/fork`;
    return this._request('POST', path, {
      slug: newSlug,
      name: options.name || newSlug,
      description: options.description,
    });
  }

  /**
   * List all environments in the project.
   * @returns {Promise<Array>} List of environment objects
   */
  async listEnvironments() {
    const path = `/api/v1/orgs/${this._org}/projects/${this._project}/environments`;
    const result = await this._request('GET', path);
    return result.environments || [];
  }
}

/**
 * Quick connect to a redlite-cloud cache.
 *
 * @param {Object} options - Configuration options
 * @param {string} [options.apiKey] - API key (or REDLITE_API_KEY env var)
 * @param {string} [options.org] - Organization slug (or REDLITE_ORG env var)
 * @param {string} [options.project] - Project slug (or REDLITE_PROJECT env var)
 * @param {string} [options.environment] - Environment slug, defaults to 'dev' (or REDLITE_ENV env var)
 * @param {string} options.cache - Cache name to connect to (required)
 * @returns {Promise<import('ioredis').Redis>} Redis-compatible client
 *
 * @example
 * ```javascript
 * const { connect } = require('redlite/cloud');
 * const redis = await connect({ cache: 'sessions' });
 * await redis.set('key', 'value');
 * ```
 */
async function connect(options = {}) {
  if (!options.cache) {
    throw new RedliteCloudError('cache option is required');
  }

  const cloud = new RedliteCloud({
    apiKey: options.apiKey,
    org: options.org,
    project: options.project,
    environment: options.environment,
  });

  return cloud.cache(options.cache);
}

module.exports = {
  RedliteCloud,
  RedliteCloudError,
  connect,
};
