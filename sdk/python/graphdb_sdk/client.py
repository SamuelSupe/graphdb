from __future__ import annotations

import math
import ssl
from urllib import parse

from .ops import OpsMixin
from .query import QueryMixin
from .read import ReadMixin
from .tenant import TenantMixin
from .transport import (
    TransportMixin,
    _ConnectionPool,
    _DEFAULT_IDLE_TTL_SECONDS,
    _MAX_ERROR_BODY_BYTES,
    _merge_headers,
)
from .write import WriteMixin

SDK_VERSION = "2.9.0"
DEFAULT_TIMEOUT_SECONDS = 60.0
_MAX_POOLED_CONNECTIONS = 16


def _validate_positive_timeout(value: float | None, name: str = "timeout") -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number")


class GraphDBClient(TenantMixin, WriteMixin, ReadMixin, QueryMixin, OpsMixin, TransportMixin):
    def __init__(
        self,
        base_url: str,
        tenant_id: str | None = None,
        timeout: float | None = DEFAULT_TIMEOUT_SECONDS,
        bearer_token: str | None = None,
        headers: dict[str, str] | None = None,
        ssl_context: ssl.SSLContext | None = None,
        max_pool_connections: int = _MAX_POOLED_CONNECTIONS,
        pool_idle_ttl: float = _DEFAULT_IDLE_TTL_SECONDS,
        max_error_body_bytes: int = _MAX_ERROR_BODY_BYTES,
        _pool: _ConnectionPool | None = None,
    ) -> None:
        raw_url = base_url.strip()
        parsed = parse.urlsplit(raw_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc or not parsed.hostname:
            raise ValueError("base_url must use http or https with a host")
        if parsed.query or parsed.fragment or "?" in raw_url or "#" in raw_url:
            raise ValueError("base_url must not include query or fragment")
        # Eagerly validate port syntax (raises ValueError on non-numeric/out-of-range port).
        _ = parsed.port
        _validate_positive_timeout(timeout, "timeout")
        _validate_positive_timeout(pool_idle_ttl, "pool_idle_ttl")
        if isinstance(max_pool_connections, bool) or not isinstance(max_pool_connections, int) or max_pool_connections < 1:
            raise ValueError("max_pool_connections must be a positive integer")
        if isinstance(max_error_body_bytes, bool) or not isinstance(max_error_body_bytes, int) or max_error_body_bytes < 1:
            raise ValueError("max_error_body_bytes must be a positive integer")
        cleaned_url = raw_url.rstrip("/")
        self.base_url = cleaned_url
        self._parsed_base = parse.urlsplit(cleaned_url)
        self.tenant_id = tenant_id
        self.timeout = timeout
        self._ssl_context = ssl_context
        self._max_error_body_bytes = max_error_body_bytes
        base_headers = {"User-Agent": f"graphdb-python-sdk/{SDK_VERSION}"}
        if bearer_token and bearer_token.strip():
            base_headers["Authorization"] = f"Bearer {bearer_token.strip()}"
        self.headers = _merge_headers(base_headers, headers)
        self._owns_pool = _pool is None
        self._pool: _ConnectionPool = (
            _pool if _pool is not None else _ConnectionPool(maxsize=max_pool_connections, idle_ttl=pool_idle_ttl)
        )

    def for_tenant(self, tenant_id: str) -> "GraphDBClient":
        return GraphDBClient(
            self.base_url,
            tenant_id=tenant_id,
            timeout=self.timeout,
            headers=self.headers,
            ssl_context=self._ssl_context,
            max_error_body_bytes=self._max_error_body_bytes,
            _pool=self._pool,
        )

    def close(self) -> None:
        if self._owns_pool:
            self._pool.close()

    def __enter__(self) -> "GraphDBClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
