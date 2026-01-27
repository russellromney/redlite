"""
Redlite Cloud client - connect to redlite-cloud service.

This module provides integration with the redlite-cloud managed service,
handling API authentication, project/environment selection, and automatic
cache creation.

**Basic usage**:
    >>> from redlite import RedliteCloud
    >>> cloud = RedliteCloud(api_key="rl_...", project="my-app")
    >>> redis = cloud.cache("sessions")  # Get or create cache
    >>> redis.set("user:123", "session_data")

**Environment-aware usage**:
    >>> cloud = RedliteCloud(
    ...     api_key="rl_...",
    ...     project="my-app",
    ...     environment="staging",  # or use REDLITE_ENV env var
    ... )

**Using environment variables**:
    # Set env vars:
    # REDLITE_API_KEY=rl_...
    # REDLITE_PROJECT=my-app
    # REDLITE_ENV=dev
    >>> cloud = RedliteCloud()
    >>> redis = cloud.cache("sessions")
"""

from __future__ import annotations

import os
from typing import Any, Dict, Optional
from urllib.parse import urljoin


class RedliteCloudError(Exception):
    """Error from Redlite Cloud API."""
    pass


class RedliteCloud:
    """
    Client for the redlite-cloud managed service.

    Handles API authentication, environment selection, and cache management.
    Returns Redis-compatible client connections for each cache.

    Args:
        api_key: API key for authentication (or set REDLITE_API_KEY env var)
        org: Organization slug (or set REDLITE_ORG env var)
        project: Project slug (or set REDLITE_PROJECT env var)
        environment: Environment slug, defaults to 'dev' (or set REDLITE_ENV env var)
        base_url: Control plane URL (default: https://api.redlite.cloud)

    Example:
        >>> cloud = RedliteCloud(api_key="rl_...", project="my-app")
        >>> redis = cloud.cache("user-sessions")
        >>> redis.set("user:123", "session_data")
        >>> redis.get("user:123")
        b'session_data'
    """

    DEFAULT_BASE_URL = "https://api.redlite.cloud"
    DEFAULT_ENVIRONMENT = "dev"

    def __init__(
        self,
        api_key: Optional[str] = None,
        org: Optional[str] = None,
        project: Optional[str] = None,
        environment: Optional[str] = None,
        base_url: Optional[str] = None,
    ):
        self._api_key = api_key or os.environ.get("REDLITE_API_KEY")
        if not self._api_key:
            raise RedliteCloudError(
                "API key required. Set api_key parameter or REDLITE_API_KEY env var."
            )

        self._org = org or os.environ.get("REDLITE_ORG")
        if not self._org:
            raise RedliteCloudError(
                "Organization required. Set org parameter or REDLITE_ORG env var."
            )

        self._project = project or os.environ.get("REDLITE_PROJECT")
        if not self._project:
            raise RedliteCloudError(
                "Project required. Set project parameter or REDLITE_PROJECT env var."
            )

        self._environment = (
            environment
            or os.environ.get("REDLITE_ENV")
            or self.DEFAULT_ENVIRONMENT
        )

        self._base_url = (
            base_url
            or os.environ.get("REDLITE_BASE_URL")
            or self.DEFAULT_BASE_URL
        )

        # Cache connection info to avoid repeated API calls
        self._cache_tokens: Dict[str, str] = {}
        self._cache_urls: Dict[str, str] = {}
        self._cache_clients: Dict[str, Any] = {}

    @property
    def environment(self) -> str:
        """Current environment slug."""
        return self._environment

    @environment.setter
    def environment(self, value: str) -> None:
        """Switch to a different environment."""
        self._environment = value
        # Clear cached connections for new environment
        self._cache_tokens.clear()
        self._cache_urls.clear()
        self._cache_clients.clear()

    def _get_headers(self) -> Dict[str, str]:
        """Get headers for API requests."""
        return {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }

    def _api_path(self, *parts: str) -> str:
        """Build API path for org/project/environment resources."""
        base = f"/api/v1/orgs/{self._org}/projects/{self._project}"
        base += f"/environments/{self._environment}"
        if parts:
            base += "/" + "/".join(parts)
        return base

    def _request(
        self,
        method: str,
        path: str,
        json: Optional[Dict] = None
    ) -> Dict[str, Any]:
        """Make an API request to the control plane."""
        try:
            import httpx
        except ImportError:
            raise ImportError(
                "Cloud mode requires httpx. Install with: pip install redlite[cloud]"
            )

        url = urljoin(self._base_url, path)

        with httpx.Client() as client:
            response = client.request(
                method=method,
                url=url,
                headers=self._get_headers(),
                json=json,
                timeout=30.0,
            )

            if response.status_code >= 400:
                try:
                    error = response.json()
                    message = error.get("error", response.text)
                except Exception:
                    message = response.text
                raise RedliteCloudError(f"API error {response.status_code}: {message}")

            return response.json()

    def cache(self, name: str, create: bool = True) -> Any:
        """
        Get a Redis-compatible client for a cache.

        Args:
            name: Cache name/identifier (e.g., "user-sessions", "workspace-123")
            create: If True, create the cache if it doesn't exist

        Returns:
            Redis-compatible client connected to the cache

        Example:
            >>> sessions = cloud.cache("sessions")
            >>> sessions.set("user:123", "data")
        """
        cache_key = f"{self._environment}:{name}"

        # Return cached client if available
        if cache_key in self._cache_clients:
            return self._cache_clients[cache_key]

        # Get or create the cache
        if create:
            try:
                cache_info = self._get_or_create_cache(name)
            except RedliteCloudError:
                # If it fails, try just getting
                cache_info = self._get_cache(name)
        else:
            cache_info = self._get_cache(name)

        # Get a connection token
        token_info = self._get_cache_token(cache_info["id"])

        # Create Redis client
        client = self._create_redis_client(
            token_info["url"],
            token_info["token"]
        )

        # Cache for reuse
        self._cache_clients[cache_key] = client

        return client

    def _get_cache(self, name: str) -> Dict[str, Any]:
        """Get cache info by name."""
        path = self._api_path("caches", name)
        return self._request("GET", path)

    def _get_or_create_cache(self, name: str) -> Dict[str, Any]:
        """Get or create a cache."""
        path = self._api_path("caches")
        return self._request("POST", path, json={"name": name, "id": name})

    def _get_cache_token(self, cache_id: str) -> Dict[str, Any]:
        """Get a connection token for a cache."""
        path = self._api_path("caches", cache_id, "token")
        return self._request("POST", path)

    def _create_redis_client(self, url: str, token: str) -> Any:
        """Create a Redis client with the given token."""
        try:
            import redis
        except ImportError:
            raise ImportError(
                "Cloud mode requires redis-py. Install with: pip install redlite[cloud]"
            )

        # The token is used as the password in the Redis URL
        # URL format: redis://:TOKEN@host:port
        return redis.from_url(url, password=token)

    def list_caches(self) -> list:
        """List all caches in the current environment."""
        path = self._api_path("caches")
        result = self._request("GET", path)
        return result.get("caches", [])

    def delete_cache(self, name: str) -> bool:
        """Delete a cache."""
        path = self._api_path("caches", name)
        self._request("DELETE", path)

        # Clear from local cache
        cache_key = f"{self._environment}:{name}"
        self._cache_clients.pop(cache_key, None)

        return True

    def fork_environment(
        self,
        source_environment: str,
        new_slug: str,
        new_name: Optional[str] = None,
        description: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Fork an environment, creating a copy with lazy hydration.

        Forked caches start unhydrated and are populated on first access
        using copy-on-read from the source environment.

        Args:
            source_environment: Slug of the environment to fork from
            new_slug: Slug for the new environment
            new_name: Display name for the new environment
            description: Optional description

        Returns:
            Info about the newly created environment

        Example:
            >>> # Fork production to debug an issue
            >>> cloud.fork_environment("prod", "debug-issue-123")
            >>> cloud.environment = "debug-issue-123"
            >>> # Now reads will hydrate from prod on first access
        """
        path = f"/api/v1/orgs/{self._org}/projects/{self._project}"
        path += f"/environments/{source_environment}/fork"

        return self._request("POST", path, json={
            "slug": new_slug,
            "name": new_name or new_slug,
            "description": description,
        })

    def list_environments(self) -> list:
        """List all environments in the project."""
        path = f"/api/v1/orgs/{self._org}/projects/{self._project}/environments"
        result = self._request("GET", path)
        return result.get("environments", [])


# Convenience function for quick setup
def connect(
    api_key: Optional[str] = None,
    org: Optional[str] = None,
    project: Optional[str] = None,
    environment: Optional[str] = None,
    cache: Optional[str] = None,
) -> Any:
    """
    Quick connect to a redlite-cloud cache.

    This is a convenience function that creates a RedliteCloud client
    and returns a Redis connection to the specified cache.

    Args:
        api_key: API key (or REDLITE_API_KEY env var)
        org: Organization slug (or REDLITE_ORG env var)
        project: Project slug (or REDLITE_PROJECT env var)
        environment: Environment slug, defaults to 'dev' (or REDLITE_ENV env var)
        cache: Cache name to connect to (required)

    Returns:
        Redis-compatible client

    Example:
        >>> from redlite.cloud import connect
        >>> redis = connect(cache="sessions")
        >>> redis.set("key", "value")
    """
    if not cache:
        raise RedliteCloudError("cache parameter is required")

    cloud = RedliteCloud(
        api_key=api_key,
        org=org,
        project=project,
        environment=environment,
    )
    return cloud.cache(cache)
