"""
agora/sinks/webhook.py
======================
``WebhookSink[T]`` — HTTP POST each record to a webhook endpoint.

Re-uses ``httpx`` from ``agora-etl` — no new dependency needed.

Typical use-cases: Slack / Discord alerts, n8n / Make automations,
custom downstream APIs that receive data via webhook.

Usage::

    sink = WebhookSink(
        url="https://hooks.slack.com/services/...",
        payload_fn=lambda r: {"text": f"New place: {r.name}"},
        max_retries=3,
    )

    # Batch mode — POST a list of records in one request:
    sink = WebhookSink(
        url="https://api.example.com/ingest",
        payload_fn=lambda r: r.model_dump(),
        batch_mode=True,
        flush_every=50,
    )
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import TYPE_CHECKING, Any, Generic, TypeVar
from urllib.parse import urlsplit

import logstruct

from agora.core.data_plane import DataPlane
from agora.core.sink import BaseSink, SinkCapabilities
from agora.sinks._buffering import buffer_records

if TYPE_CHECKING:
    from collections.abc import Callable

    from agora.core.writer import WriteResult

try:
    import httpx

    _HTTPX_AVAILABLE = True
except ImportError:
    _HTTPX_AVAILABLE = False

T = TypeVar("T")
logger = logstruct.getLogger(__name__)


class WebhookSink(BaseSink[T], Generic[T]):
    """POST each record (or batch) to an HTTP webhook endpoint.

    Parameters
    ----------
    url:
        Webhook URL to POST to.
    payload_fn:
        ``(record: T) -> Any`` — converts a record to a JSON-serializable
        payload.  In batch mode this is called per record; the list of
        payloads is then sent as a JSON array.
    headers:
        Extra HTTP headers (e.g. ``{"Authorization": "Bearer ..."}``)
        merged with ``Content-Type: application/json``.
    max_retries:
        Retry attempts on 429 / 5xx responses (default: 3).
    timeout:
        Per-request timeout in seconds (default: 30).
    batch_mode:
        If ``True``, buffer records and POST them as a JSON array.
    flush_every:
        (batch_mode only) Flush after this many records (default: 50).
    """

    sink_name = "webhook"

    def __init__(
        self,
        url: str,
        payload_fn: Callable[[T], Any] | None = None,
        headers: dict[str, str] | None = None,
        max_retries: int = 3,
        timeout: int = 30,
        batch_mode: bool = False,
        flush_every: int = 50,
    ) -> None:
        if not _HTTPX_AVAILABLE:
            raise ImportError("WebhookSink requires httpx. Install via: pip install agora-etl")
        if max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {max_retries}")
        self._url = url
        self._safe_url = _redact_url(url)
        self._payload_fn = payload_fn or _default_payload
        self._headers = {"Content-Type": "application/json", **(headers or {})}
        self._max_retries = max_retries
        self._timeout = timeout
        self._batch_mode = batch_mode
        self._flush_every = flush_every
        self._log_filter = _HttpxUrlFilter(url)
        # Checked payloads, so one bad record can never block the rest.
        self._buffer: list[Any] = []
        self._client: httpx.AsyncClient | None = None

    # ------------------------------------------------------------------ #
    # Lifecycle                                                            #
    # ------------------------------------------------------------------ #

    async def open(self) -> None:
        self._client = httpx.AsyncClient(
            headers=self._headers,
            timeout=self._timeout,
            follow_redirects=True,
        )

    def sink_capabilities(self) -> SinkCapabilities:
        native_planes: tuple[DataPlane, ...]
        if self._batch_mode:
            native_planes = (
                DataPlane.PYTHON_ROWS,
                DataPlane.PYTHON_BATCHES,
            )
        else:
            native_planes = (DataPlane.PYTHON_ROWS,)
        return SinkCapabilities(
            accepted_data_planes=native_planes,
            native_data_planes=native_planes,
            parallel_writes_safe=False,
            ordered_writes_required=True,
        )

    async def close(self) -> None:
        await self.flush()
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    # ------------------------------------------------------------------ #
    # Write                                                                #
    # ------------------------------------------------------------------ #

    def has_pending_writes(self) -> bool:
        return bool(self._buffer)

    async def write(self, record: T) -> None:
        if self._batch_mode:
            self._buffer.append(self._build_payload(record))
            if len(self._buffer) >= self._flush_every:
                await self.flush()
        else:
            payload = self._payload_fn(record)
            await self._post_with_retry(payload)

    async def write_batch(self, records: list[T]) -> None | list[WriteResult]:
        if self._batch_mode:
            results = buffer_records(records, self._build_payload, self._buffer)
            if len(self._buffer) >= self._flush_every:
                await self.flush()
            return results
        for record in records:
            await self.write(record)
        return None

    def _build_payload(self, record: T) -> Any:
        """Build one payload, raising here so the error stays on that record."""
        payload = self._payload_fn(record)
        # Encode as httpx will at flush time, to surface unserializable values.
        httpx.Request("POST", "http://localhost", json=payload)
        return payload

    async def flush(self) -> None:
        if not self._buffer:
            return
        payloads = list(self._buffer)
        await self._post_with_retry(payloads)
        del self._buffer[: len(payloads)]

    # ------------------------------------------------------------------ #
    # Internal                                                             #
    # ------------------------------------------------------------------ #

    async def _post_once(self, payload: Any) -> None:
        """POST once, raising only errors that do not reveal the webhook URL.

        httpx puts the full URL in its messages, and webhook URLs often carry a
        token. The safe error is raised outside the ``except`` block so the
        original is not attached to it and printed with the traceback.
        """
        assert self._client is not None
        safe_error: httpx.HTTPError
        httpx_logger = logging.getLogger("httpx")
        httpx_logger.addFilter(self._log_filter)
        try:
            resp = await self._client.post(self._url, json=payload)
            resp.raise_for_status()
        except httpx.HTTPStatusError as exc:
            safe_error = httpx.HTTPStatusError(
                f"HTTP {exc.response.status_code} from webhook {self._safe_url}",
                request=exc.request,
                response=exc.response,
            )
        except httpx.RequestError as exc:
            safe_error = type(exc)(_redact_message(str(exc), self._url, self._safe_url))
        else:
            logger.debug("webhook_sink_posted", url=self._safe_url, status=resp.status_code)
            return
        finally:
            httpx_logger.removeFilter(self._log_filter)
        raise safe_error

    async def _post_with_retry(self, payload: Any) -> None:
        if self._client is None:
            self._client = httpx.AsyncClient(
                headers=self._headers,
                timeout=self._timeout,
                follow_redirects=True,
            )
        last_exc: Exception | None = None
        max_attempts = self._max_retries + 1
        for attempt in range(1, max_attempts + 1):
            try:
                await self._post_once(payload)
                return
            except httpx.HTTPStatusError as exc:
                last_exc = exc
                status = exc.response.status_code
                if status == 429 or status >= 500:
                    if attempt >= max_attempts:
                        break
                    wait = 2**attempt
                    logger.warning(
                        "webhook_sink_retry",
                        url=self._safe_url,
                        status=status,
                        attempt=attempt,
                        wait_s=wait,
                    )
                    await asyncio.sleep(wait)
                else:
                    logger.error(  # noqa: TRY400 - the raised error is reported by the runtime
                        "webhook_sink_error",
                        url=self._safe_url,
                        status=status,
                        error=str(exc),
                    )
                    raise
            except httpx.RequestError as exc:
                last_exc = exc
                if attempt >= max_attempts:
                    break
                logger.warning(
                    "webhook_sink_request_error",
                    url=self._safe_url,
                    error=str(exc),
                    attempt=attempt,
                )
                await asyncio.sleep(attempt)
        raise RuntimeError(
            f"WebhookSink POST {self._safe_url} failed after {self._max_retries} retries"
        ) from last_exc


class _HttpxUrlFilter(logging.Filter):
    """Redact the webhook URL in httpx's own INFO line for each request."""

    def __init__(self, url: str) -> None:
        super().__init__()
        self._host = httpx.URL(url).host

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.args, tuple):
            record.args = tuple(
                _redact_url(str(arg))
                if isinstance(arg, httpx.URL) and arg.host == self._host
                else arg
                for arg in record.args
            )
        return True


def _default_payload(record: Any) -> Any:
    if hasattr(record, "model_dump"):
        return record.model_dump()
    if hasattr(record, "__dict__"):
        return record.__dict__
    return record


def _redact_url(url: str) -> str:
    """Keep only scheme and host: webhook tokens live in the path or query."""
    try:
        parsed = urlsplit(url)
        port = parsed.port
    except ValueError:
        return "<invalid-url>"

    host = parsed.hostname or ""
    if port is not None:
        host = f"{host}:{port}"
    if parsed.username or parsed.password:
        host = f"<redacted>@{host}"
    has_detail = parsed.path not in {"", "/"} or bool(parsed.query)
    return f"{parsed.scheme}://{host}{'/<redacted>' if has_detail else ''}"


def _redact_message(message: str, url: str, safe_url: str) -> str:
    """Remove URLs, and any bare path or query of *url*, from an error message."""
    message = re.sub(r"https?://[^\s'\"]+", safe_url, message.replace(url, safe_url))
    try:
        parsed = urlsplit(url)
    except ValueError:
        return message
    for part in (parsed.path, parsed.query):
        if len(part) > 1:
            message = message.replace(part, "<redacted>")
    return message
