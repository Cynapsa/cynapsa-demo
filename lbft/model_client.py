"""Small HTTPS model client shared by the LB/FT specialists."""

from __future__ import annotations

import os
from typing import Any

import httpx


class ModelError(RuntimeError):
    """Safe failure without upstream response bodies or credentials."""

    def __init__(self, status_code: int | None):
        self.status_code = status_code
        super().__init__(f"model request failed (HTTP {status_code})" if status_code else "model request failed")


class ModelClient:
    def __init__(self, api_key: str, *, base_url: str, model: str,
                 transport: httpx.BaseTransport | None = None) -> None:
        # Secret managers commonly preserve the newline used when a key is
        # uploaded. Whitespace in an Authorization header is invalid.
        api_key = api_key.strip()
        if not api_key or not model:
            raise ValueError("model API key and model are required")
        root = base_url.rstrip("/")
        parsed = httpx.URL(root)
        if parsed.scheme != "https" or not parsed.host:
            raise ValueError("model base URL must use HTTPS")
        if not root.endswith("/v1"):
            root += "/v1"
        self.model = model
        self._client = httpx.Client(
            base_url=root + "/", headers={"Authorization": f"Bearer {api_key}"},
            timeout=12.0, transport=transport,
        )

    @classmethod
    def from_environment(cls) -> "ModelClient":
        return cls(os.environ.get("LITELLM_API_KEY", ""),
                   base_url=os.environ.get("LITELLM_BASE_URL", "https://api.openai.com"),
                   model=os.environ.get("LITELLM_MODEL", "gpt-4.1-mini"))

    def complete(self, messages: list[dict[str, Any]], *, tools: list[dict[str, Any]] | None = None,
                 tool_choice: str | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"model": self.model, "messages": messages}
        if tools is not None:
            payload["tools"] = tools
            payload["parallel_tool_calls"] = False
        if tool_choice is not None:
            payload["tool_choice"] = tool_choice
        try:
            response = self._client.post("chat/completions", json=payload)
        except httpx.HTTPError as exc:
            raise ModelError(None) from exc
        if response.status_code >= 400:
            raise ModelError(response.status_code)
        try:
            message = response.json()["choices"][0]["message"]
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise ModelError(None) from exc
        if not isinstance(message, dict):
            raise ModelError(None)
        return message
