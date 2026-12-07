"""Shared GitHub Actions OIDC token cache and retrying RPC transport."""
from __future__ import annotations

import json
import os
import random
import re
import threading
import time
import urllib.parse
import urllib.request

RETRY_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})


class RPCTransientError(RuntimeError):
    """Retryable transport/RPC failures exhausted this call's retry budget."""


def fetch_oidc_token(audience: str, timeout: int = 15) -> str:
    """Request a short-lived GitHub Actions OIDC JWT for the given audience."""
    base = os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"]
    query = urllib.parse.urlencode({"audience": audience})
    url = base + ("&" if "?" in base else "?") + query
    request = urllib.request.Request(
        url,
        headers={"Authorization": "Bearer " + os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"]},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)["value"]


class OfflinePoolSession:
    """A fail-closed stub: legacy transport tests may inject a fake response."""
    def post(self, *args, **kwargs):
        raise RuntimeError("舊工作池已停用，正式流程必須使用 GitHub runner 工作池")


class OIDCRpcClient:
    """Offline-only compatibility transport for the original retry contract."""

    def __init__(
        self,
        endpoint: str,
        audience: str,
        *,
        label: str,
        session=None,
        timeout: int = 20,
        send_json: bool = True,
    ):
        import requests

        if urllib.parse.urlparse(endpoint).hostname != "pool-test.invalid":
            raise RuntimeError("禁止使用遠端舊工作池；請使用 GitHub runner 工作池")
        self.endpoint = endpoint
        self.audience = audience
        self.label = label
        self.http = session if session is not None else OfflinePoolSession()
        self.timeout = timeout
        self.send_json = send_json
        self.lock = threading.RLock()
        self.token: str | None = None
        self.token_until: float = 0.0
        self.calls = 0
        self.rate_limits = 0
        self.retry_seconds = 0.0
        self.http_seconds = 0.0

    def get_token(self) -> str:
        if self.token is None or time.monotonic() >= self.token_until:
            self.token = fetch_oidc_token(self.audience)
            self.token_until = time.monotonic() + 180
        return self.token

    def post(
        self,
        op: str,
        args: dict,
        *,
        sleep_fn=time.sleep,
        rand_fn=random.random,
    ):
        import requests

        payload = {"op": op, "args": args}
        body = None if self.send_json else json.dumps(payload, separators=(",", ":")).encode()
        with self.lock:
            last_status = None
            last_error = None
            for attempt in range(5):
                retry_after = 0.0
                try:
                    token = self.get_token()
                    self.calls += 1
                    started = time.monotonic()
                    headers = {
                        "Content-Type": "application/json",
                        "X-FR-Workflow-Token": token,
                    }
                    try:
                        if self.send_json:
                            response = self.http.post(
                                self.endpoint,
                                json=payload,
                                headers=headers,
                                timeout=self.timeout,
                            )
                        else:
                            response = self.http.post(
                                self.endpoint,
                                data=body,
                                headers=headers,
                                timeout=self.timeout,
                            )
                    finally:
                        self.http_seconds += time.monotonic() - started

                    last_status = response.status_code
                    last_error = None
                    if response.status_code == 200:
                        return response.json()
                    if response.status_code in (401, 403):
                        # 403 is a workflow identity rejection, NOT a rate limit.
                        # A new OIDC assertion may repair an intermittent claim
                        # mismatch. Never bypass authorization or reuse the token.
                        self.token = None
                        self.token_until = 0.0
                        if attempt == 4:
                            break
                        delay = min(20, 2 ** attempt) + rand_fn()
                        self.retry_seconds += delay
                        print("FOODRADAR_OIDC_AUTH_RETRY=" + json.dumps({
                            "label": self.label, "op": op,
                            "status": response.status_code, "attempt": attempt + 1,
                        }), flush=True)
                        sleep_fn(delay)
                        continue
                    if response.status_code == 429:
                        self.rate_limits += 1
                    if response.status_code not in RETRY_STATUS_CODES:
                        raise RuntimeError(f"{self.label} {op}: HTTP {response.status_code}") from None
                    # Record only a safe structured error code, never response bodies or credentials.
                    try:
                        code = response.json().get("code")
                        if isinstance(code, str) and re.fullmatch(r"[A-Za-z0-9_]{1,32}", code):
                            last_error = code
                    except (ValueError, AttributeError):
                        pass
                    try:
                        retry_after = max(0.0, float(response.headers.get("Retry-After", "0")))
                    except ValueError:
                        retry_after = 0.0
                except (requests.RequestException, OSError) as exc:
                    # Do not emit exception text: an OIDC URL may contain credentials.
                    last_status = None
                    last_error = type(exc).__name__

                print("FOODRADAR_RPC_TRANSIENT=" + json.dumps({
                    "label": self.label, "op": op, "status": last_status,
                    "error": last_error, "attempt": attempt + 1,
                }), flush=True)
                if attempt == 4:
                    break
                delay = max(retry_after, min(20, 2 ** attempt) + rand_fn())
                self.retry_seconds += delay
                sleep_fn(delay)

            if last_status in (401, 403):
                raise RuntimeError(
                    f"{self.label} {op}: HTTP {last_status} after 5 fresh OIDC attempts"
                )
            raise RPCTransientError(
                f"{self.label} {op} exhausted retries (HTTP {last_status}, error={last_error})"
            )
