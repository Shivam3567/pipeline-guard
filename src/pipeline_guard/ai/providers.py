"""LLM providers behind one tiny interface.

All hosted providers expose an OpenAI-compatible ``/chat/completions``
endpoint, so a single HTTP client covers Groq, OpenAI and a local Ollama
server. That keeps the dependency surface small enough to audit: no vendor SDK
is imported at runtime, and swapping providers is an environment-variable
change (``LLM_PROVIDER``) rather than a code change.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from typing import Protocol

from ..config import Settings


class ProviderError(RuntimeError):
    """Raised when an LLM provider is misconfigured or returns an error."""


class SqlGenerator(Protocol):
    """Anything that turns a chat prompt into (hopefully) SQL text."""

    name: str
    supports_repair: bool

    def generate(self, system: str, user: str) -> str:  # pragma: no cover - protocol
        ...


DEFAULT_BASE_URLS = {
    "groq": "https://api.groq.com/openai/v1",
    "openai": "https://api.openai.com/v1",
    "ollama": "http://localhost:11434/v1",
}

API_KEY_ENV = {
    "groq": "GROQ_API_KEY",
    "openai": "OPENAI_API_KEY",
}


class OpenAiCompatibleGenerator:
    """Chat-completions client shared by Groq, OpenAI and Ollama."""

    supports_repair = True

    def __init__(
        self,
        *,
        name: str,
        base_url: str,
        model: str,
        api_key: str | None,
        timeout_seconds: int,
        temperature: float,
    ) -> None:
        self.name = name
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.api_key = api_key
        self.timeout_seconds = timeout_seconds
        self.temperature = temperature

    @property
    def endpoint(self) -> str:
        return f"{self.base_url}/chat/completions"

    def generate(self, system: str, user: str) -> str:
        payload = {
            "model": self.model,
            "temperature": self.temperature,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
        }
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        request = urllib.request.Request(  # noqa: S310 - http(s) from config
            self.endpoint,
            data=json.dumps(payload).encode("utf-8"),
            headers=headers,
            method="POST",
        )

        try:
            with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:  # noqa: S310
                body = json.load(response)
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")[:500]
            raise ProviderError(
                f"{self.name} returned HTTP {exc.code}: {detail}"
            ) from exc
        except (urllib.error.URLError, TimeoutError) as exc:
            raise ProviderError(
                f"{self.name} request to {self.endpoint} failed: {exc}"
            ) from exc

        try:
            return str(body["choices"][0]["message"]["content"])
        except (KeyError, IndexError, TypeError) as exc:
            raise ProviderError(
                f"{self.name} response did not contain choices[0].message.content"
            ) from exc


def build_generator(settings: Settings) -> SqlGenerator:
    """Create the configured provider, failing loudly when credentials are absent."""
    provider = settings.ai.provider
    if provider == "offline":
        from .offline import OfflineSqlGenerator

        return OfflineSqlGenerator(settings)

    if provider not in DEFAULT_BASE_URLS:
        raise ProviderError(f"unknown ai.provider '{provider}'")

    base_url = settings.ai.base_url or DEFAULT_BASE_URLS[provider]
    key_env = API_KEY_ENV.get(provider)
    api_key: str | None = None
    if key_env:
        api_key = os.environ.get(key_env)
        if not api_key:
            raise ProviderError(
                f"ai.provider={provider} requires {key_env}. "
                f"Set it, or run with LLM_PROVIDER=offline for a credential-free demo."
            )

    return OpenAiCompatibleGenerator(
        name=provider,
        base_url=base_url,
        model=settings.ai.model,
        api_key=api_key,
        timeout_seconds=settings.ai.timeout_seconds,
        temperature=settings.ai.temperature,
    )
