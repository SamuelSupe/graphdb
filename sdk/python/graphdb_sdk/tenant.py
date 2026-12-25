from __future__ import annotations

from typing import Any
from urllib import parse


class TenantMixin:
    def create_tenant(self, tenant_id: str, **metadata: Any) -> dict:
        return self._json("POST", "/v1/tenants", tenant_id=None, body={"tenant_id": tenant_id, **metadata})

    def list_tenants(self, include_legacy: bool = False, *, limit: int | None = None, q: str = "", cursor: str = "") -> dict:
        """List all tenants, or a live ID-search page when limit/q/cursor is supplied.

        Paged responses include total and optional next_cursor. Reuse the same q
        with next_cursor. Limits are 1–200; legacy discovery scans storage objects.
        """
        query = {"include_legacy": include_legacy}
        if limit is not None:
            query["limit"] = limit
        if q:
            query["q"] = q
        if cursor:
            query["cursor"] = cursor
        return self._json("GET", "/v1/tenants", tenant_id=None, query=query)

    def get_tenant(self, tenant_id: str) -> dict:
        return self._json("GET", f"/v1/tenants/{self._escape(tenant_id)}", tenant_id=None)

    def update_tenant(self, tenant_id: str, **metadata: Any) -> dict:
        return self._json("PUT", f"/v1/tenants/{self._escape(tenant_id)}", tenant_id=None, body=metadata)

    def disable_tenant(self, tenant_id: str) -> dict:
        return self._tenant_action(tenant_id, "disable")

    def enable_tenant(self, tenant_id: str) -> dict:
        return self._tenant_action(tenant_id, "enable")

    def delete_tenant(self, tenant_id: str) -> dict:
        return self._json("DELETE", f"/v1/tenants/{self._escape(tenant_id)}", tenant_id=None)

    def purge_tenant(self, tenant_id: str, force: bool = False) -> dict:
        return self._json("POST", f"/v1/tenants/{self._escape(tenant_id)}/purge", tenant_id=None, query={"force": force})

    def clone_tenant(self, source_tenant_id: str, target_tenant_id: str, **metadata: Any) -> dict:
        body = {"target_tenant_id": target_tenant_id, **metadata}
        return self._json("POST", f"/v1/tenants/{self._escape(source_tenant_id)}/clone", tenant_id=None, body=body)

    def backup_tenant(self, tenant_id: str, *, destination: str = "local") -> dict:
        return self._json("POST", f"/v1/tenants/{self._escape(tenant_id)}/backup", tenant_id=None, body={"destination": destination})

    def get_backup_automation(self) -> dict:
        """Return the last observed scheduled cycle for this client's tenant."""
        return self._json("GET", "/v1/backup-automation")

    def reset_backup_automation(self) -> dict:
        """Abandon the retry checkpoint; conflicts while a backup is active."""
        return self._json("POST", "/v1/backup-automation/reset")

    def list_object_backups(self, tenant_id: str, *, cursor: str = "", limit: int = 20) -> dict:
        return self._json("GET", f"/v1/tenants/{self._escape(tenant_id)}/backups", tenant_id=None, query={"cursor": cursor, "limit": limit})

    def restore_tenant(self, tenant_id: str, backup_key: str, overwrite: bool = False, dry_run: bool = False, *, source_tenant_id: str | None = None) -> dict:
        """Restore the same tenant, or declare a source for a private platform migration."""
        body = {"backup_key": backup_key, "overwrite": overwrite, "dry_run": dry_run}
        if source_tenant_id is not None:
            body["source_tenant_id"] = source_tenant_id
        return self._json("POST", f"/v1/tenants/{self._escape(tenant_id)}/restore", tenant_id=None, body=body)

    def restore_drill_tenant(self, tenant_id: str, params: dict | None = None) -> dict:
        return self._json("POST", f"/v1/tenants/{self._escape(tenant_id)}/restore-drill", tenant_id=None, body=params or {})

    def _tenant_action(self, tenant_id: str, action: str) -> dict:
        return self._json("POST", f"/v1/tenants/{self._escape(tenant_id)}/{action}", tenant_id=None)

    def _escape(self, value: str) -> str:
        if not isinstance(value, str) or value in ("", ".", ".."):
            raise ValueError(f"invalid path segment {value!r}")
        return parse.quote(value, safe="")
