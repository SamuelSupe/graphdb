from __future__ import annotations

import json
from typing import Iterator

from .errors import GraphDBAPIError


class NDJSONStream:
    def __init__(self, response, *, require_done: bool = False) -> None:
        self._response = response
        self._require_done = require_done

    def __iter__(self) -> Iterator[dict]:
        try:
            yield from self._items()
        finally:
            self.close()

    def _items(self) -> Iterator[dict]:
        done = False
        for line in self._response:
            if not line:
                continue
            text = line.decode("utf-8").strip()
            if text:
                item = json.loads(text)
                if not isinstance(item, dict):
                    raise ValueError("expected JSON object in NDJSON stream")
                done = done or item.get("done") is True
                if item.get("done") is True and (item.get("error") or item.get("code")):
                    raw_code = item.get("code")
                    code = raw_code if isinstance(raw_code, str) else ""
                    raw_msg = item.get("message") or item.get("error") or code
                    message = raw_msg if isinstance(raw_msg, str) else str(raw_msg)
                    raise GraphDBAPIError(
                        200,
                        code=code,
                        message=message,
                        retryable=bool(item.get("retryable")),
                        detail=item.get("detail"),
                        body=line,
                    )
                yield item
        if self._require_done and not done:
            raise EOFError("stream ended without a done marker")

    def close(self) -> None:
        self._response.close()

    def __enter__(self) -> "NDJSONStream":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
