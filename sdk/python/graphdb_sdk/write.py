from __future__ import annotations

from typing import Any
from urllib import parse


class WriteMixin:
    def commit(
        self,
        mutations: dict,
        expected_version: int | None = None,
        idempotency_key: str = "",
        write_queue_timeout_ms: int | None = None,
        write_execution_timeout_ms: int | None = None,
    ) -> dict:
        body: dict[str, Any] = {"mutations": mutations}
        if expected_version is not None:
            body["expected_version"] = expected_version
        if idempotency_key:
            body["idempotency_key"] = idempotency_key
        query = {}
        if write_queue_timeout_ms is not None:
            query["write_queue_timeout_ms"] = str(write_queue_timeout_ms)
        if write_execution_timeout_ms is not None:
            query["write_execution_timeout_ms"] = str(write_execution_timeout_ms)
        return self._json("POST", "/v1/commits", query=query or None, body=body)

    def async_commit(self, mutations: dict) -> dict:
        return self._json("POST", "/v1/async_commits", body={"mutations": mutations})

    def ingest(self, batch: dict) -> dict:
        return self._json("POST", "/v1/ingest/batches", body=batch, headers={"Prefer": "wait=committed"})

    def accept_ingest(self, batch: dict) -> dict:
        return self._json("POST", "/v1/ingest/batches", body=batch)

    def get_ingest_batch_status(self, source: str, collector_id: str, batch_id: str) -> dict:
        parts = (parse.quote(value, safe="") for value in (source, collector_id, batch_id))
        return self._json("GET", "/v1/ingest/batches/" + "/".join(parts))

    def get_source_policy(self) -> dict:
        return self._json("GET", "/v1/source-policy")

    def put_source_policy(self, policy: dict) -> dict:
        return self._json("PUT", "/v1/source-policy", body=policy)

    def get_tenant_config(self) -> dict:
        return self._json("GET", "/v1/tenant-config")

    def put_tenant_config(self, config: dict) -> dict:
        return self._json("PUT", "/v1/tenant-config", body=config)
