"""
src.flags.llm
One structured request to a hosted language model. Groq today (OpenAI-compatible endpoint, strict JSON schema);
another provider needs only a class with the same `name`, `model` and `ask`.

The key comes from GROQ_API_KEY and is never logged or stored.
"""

from __future__ import annotations

import json
import os
import time

import requests


class LLMError(Exception):
    """This request failed; others may still work."""


class LLMUnavailable(LLMError):
    """No further request will work now (no key, key refused, or the provider's limit is used up)."""


class GroqClient:
    name = "groq"
    URL = "https://api.groq.com/openai/v1/chat/completions"
    MAX_WAIT = 65  # a longer wait means the daily limit, not the per-minute one

    def __init__(self, model: str, effort: str = "low", timeout: int = 90, sleep=time.sleep):
        from dotenv import load_dotenv

        load_dotenv()
        self._key = os.getenv("GROQ_API_KEY", "").strip()
        if not self._key:
            raise LLMUnavailable("GROQ_API_KEY is not set")
        self.model, self.effort, self.timeout, self._sleep = model, effort, timeout, sleep

    def ask(self, system: str, user: str, schema: dict, max_tokens: int = 3000) -> dict:
        """-> {"data": parsed JSON, "prompt_tokens": n, "completion_tokens": n}"""
        body = {"model": self.model, "reasoning_effort": self.effort, "temperature": 0,
                "max_completion_tokens": max_tokens,
                "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
                "response_format": {"type": "json_schema",
                                    "json_schema": {"name": "news_review", "strict": True, "schema": schema}}}
        for attempt in range(4):
            try:
                r = requests.post(self.URL, json=body, timeout=self.timeout,
                                  headers={"Authorization": f"Bearer {self._key}"})
            except requests.RequestException as ex:
                if attempt >= 1:
                    raise LLMError(f"network: {type(ex).__name__}") from None
                self._sleep(5)
                continue
            if r.status_code == 429:
                wait = _seconds(r.headers.get("retry-after"))
                if wait > self.MAX_WAIT or attempt == 3:
                    raise LLMUnavailable("rate limit reached")
                self._sleep(wait + 1)
                continue
            if r.status_code in (401, 403):
                raise LLMUnavailable(f"the provider refused the key (HTTP {r.status_code})")
            if r.status_code >= 500 and attempt == 0:
                self._sleep(5)
                continue
            if r.status_code != 200:
                raise LLMError(f"HTTP {r.status_code}: {_error_code(r)}")
            return self._parse(r)
        raise LLMError("no answer after retries")

    @staticmethod
    def _parse(r) -> dict:
        try:
            body = r.json()
            choice, usage = body["choices"][0], body.get("usage") or {}
            if choice.get("finish_reason") != "stop":
                raise LLMError(f"incomplete answer ({choice.get('finish_reason')})")
            return {"data": json.loads(choice["message"]["content"]),
                    "prompt_tokens": usage.get("prompt_tokens", 0),
                    "completion_tokens": usage.get("completion_tokens", 0)}
        except (ValueError, KeyError, IndexError, TypeError) as ex:
            raise LLMError(f"unreadable answer: {type(ex).__name__}") from None


def _seconds(value) -> float:
    try:
        return max(0.0, float(value))
    except (TypeError, ValueError):
        return 15.0


def _error_code(r) -> str:
    try:
        return str((r.json().get("error") or {}).get("code") or "")[:80]
    except ValueError:
        return ""
