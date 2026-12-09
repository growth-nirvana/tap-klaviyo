"""REST client handling, including KlaviyoStream base class.

Requests (the `aria` branch):

- A User-Agent naming the caller (``user_agent`` in the config, else DEFAULT_USER_AGENT).
- A 429 waits the seconds Klaviyo's ``Retry-After`` gives (its rate limits are per endpoint, with
  a one-second burst and a one-minute steady window), else backs off exponentially; a 429, a 5xx
  or a dropped connection is tried MAX_TRIES times in all.
- A request that fails for good logs one ``REQUEST FAILED {json}`` line (fixed fields only: never
  the key, never a response body) and stops the run. A refused key (401) or a key without a scope
  a stream needs (403) is never retried, and says so in plain words.

Child streams (a campaign's messages, a flow's actions, a profile's global exclusions, ...) are
read for the parents their parent stream reads: on an incremental run, the parents changed since
its bookmark. An incremental parent's state lists the children read for every parent
(``children_read_whole``). A selected child not listed (newly selected, or the state reset) makes
the parent read from the beginning, not from its bookmark, so the child fills on that run; once
the run finishes the parent, the list is the children selected. The list is the parent's, not
each child's: a child with no rows (no SCHEMA) has no bookmark the runner keeps.
"""

from __future__ import annotations

import json
import random
import sys
from datetime import datetime, timezone
from functools import cached_property
from http import HTTPStatus
from typing import TYPE_CHECKING, Any
from urllib.parse import ParseResult, parse_qs, urlparse

import backoff
import requests
from singer_sdk import SchemaDirectory, StreamSchema
from singer_sdk.authenticators import APIKeyAuthenticator
from singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from singer_sdk.pagination import BaseHATEOASPaginator
from singer_sdk.streams import RESTStream

from tap_klaviyo import schemas

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from typing import TypedDict

    from singer_sdk.helpers.types import Context
    from singer_sdk.streams import Stream

    class KlaviyoPaginatedResponse(TypedDict):
        """Klaviyo response dict for paginated endpoints."""

        data: list[dict[str, Any]]
        links: dict[str, str]


SCHEMAS_DIR = SchemaDirectory(schemas)
UTC = timezone.utc
DEFAULT_START_DATE = datetime(2000, 1, 1, tzinfo=UTC).isoformat()
DEFAULT_USER_AGENT = "aria-singer-taps (tap-klaviyo)"

# A 429, a 5xx or a dropped connection: tried this many times in all.
MAX_TRIES = 8
# Waits between tries without a Retry-After: 2, 4, 8, 16, 32, then 60 seconds.
BACKOFF_FACTOR = 2
MAX_BACKOFF_SECONDS = 60
# A Retry-After longer than this is cut to it (Klaviyo's steady windows are one minute).
MAX_RETRY_AFTER_SECONDS = 300
TAP_NAME = "tap-klaviyo"
# Klaviyo's error codes are short words (not_authenticated); anything longer isn't repeated.
MAX_CODE_LENGTH = 80
# In an incremental parent's state: its children read for every parent (the module's docstring).
CHILDREN_READ_WHOLE = "children_read_whole"


def retry_after_seconds(response: requests.Response | None) -> float | None:
    """The seconds a 429's Retry-After header asks for (an integer), capped; else None."""
    if response is None:
        return None
    header = response.headers.get("Retry-After")
    if header is None:
        return None
    try:
        seconds = float(str(header).strip())
    except ValueError:
        return None
    return min(max(seconds, 0.0), MAX_RETRY_AFTER_SECONDS)


def error_code(response: requests.Response) -> str | None:
    """The first error's ``code`` in Klaviyo's JSON:API error body, if it is a plain word."""
    try:
        body = response.json()
    except ValueError:
        return None
    errors = body.get("errors") if isinstance(body, dict) else None
    if not errors or not isinstance(errors, list) or not isinstance(errors[0], dict):
        return None
    code = errors[0].get("code")
    if isinstance(code, str) and code.replace("_", "").isalnum() and len(code) <= MAX_CODE_LENGTH:
        return code
    return None


class KlaviyoPaginator(BaseHATEOASPaginator):
    """HATEOAS paginator for the Klaviyo API."""

    @override
    def get_next_url(self, response: requests.Response) -> str | None:
        data: KlaviyoPaginatedResponse = response.json()
        return data.get("links", {}).get("next")


class KlaviyoStream(RESTStream[ParseResult]):
    """Klaviyo stream class."""

    url_base = "https://a.klaviyo.com/api"
    records_jsonpath = "$[data][*]"
    max_page_size: int | None = None
    schema = StreamSchema(SCHEMAS_DIR)

    @override
    @property
    def authenticator(self) -> APIKeyAuthenticator:
        """Return a new authenticator object.

        Returns:
            An authenticator instance.
        """
        return APIKeyAuthenticator(
            key="Authorization",
            value=f"Klaviyo-API-Key {self.config['auth_token']}",
            location="header",
        )

    @override
    @property
    def http_headers(self) -> dict[str, str]:
        """Return the http headers needed."""
        return {"revision": self.config["revision"]}

    @override
    @cached_property
    def user_agent(self) -> str:
        return str(self.config.get("user_agent") or DEFAULT_USER_AGENT)

    # --- Retries -------------------------------------------------------------------------------

    @override
    def backoff_max_tries(self) -> int:
        return MAX_TRIES

    @override
    def backoff_wait_generator(self) -> Generator[float, None, None]:
        """Retry-After when Klaviyo sends one (a 429), else 2, 4, 8, 16, 32, 60 ... seconds."""
        tries = 0

        def wait(exc: Exception) -> float:
            nonlocal tries
            tries += 1
            response = exc.response if isinstance(exc, RetriableAPIError) else None
            asked = retry_after_seconds(response)
            if asked is not None:
                # A little extra so the window has surely turned when the retry is sent.
                return asked + 1.0
            return float(min(BACKOFF_FACTOR**tries, MAX_BACKOFF_SECONDS))

        return self.backoff_runtime(value=wait)

    @override
    def backoff_jitter(self, value: float) -> float:
        # Up to a tenth more, never less: a Retry-After is a minimum.
        return value * random.uniform(1.0, 1.1)  # noqa: S311

    @override
    def request_decorator(
        self, func: Callable[..., requests.Response]
    ) -> Callable[..., requests.Response]:
        """The SDK's retry decorator, plus one REQUEST FAILED line when the tries run out."""
        decorator: Callable[..., Callable[..., requests.Response]] = backoff.on_exception(
            self.backoff_wait_generator,
            (
                ConnectionResetError,
                RetriableAPIError,
                requests.exceptions.Timeout,
                requests.exceptions.ConnectionError,
                requests.exceptions.ChunkedEncodingError,
                requests.exceptions.ContentDecodingError,
            ),
            max_tries=self.backoff_max_tries,
            on_backoff=self.backoff_handler,
            on_giveup=self._gave_up,
            jitter=self.backoff_jitter,
            logger=self.logger,
        )
        return decorator(func)

    @override
    def backoff_handler(self, details: Any) -> None:
        exc = details.get("exception")
        status = (
            exc.response.status_code
            if isinstance(exc, RetriableAPIError) and exc.response is not None
            else None
        )
        self.logger.warning(
            "klaviyo %s: %s (try %s of %s), waiting %.0fs",
            self.name,
            status or type(exc).__name__,
            details.get("tries"),
            MAX_TRIES,
            details.get("wait") or 0,
        )

    def _gave_up(self, details: Any) -> None:  # noqa: ANN401
        exc = details.get("exception")
        response = exc.response if isinstance(exc, RetriableAPIError) else None
        self.request_failed(
            status=response.status_code if response is not None else None,
            error=(error_code(response) if response is not None else None) or type(exc).__name__,
            attempts=int(details.get("tries") or MAX_TRIES),
            seconds=float(details.get("elapsed") or 0),
        )

    def request_failed(
        self,
        *,
        status: int | None,
        error: str | None,
        attempts: int,
        seconds: float,
    ) -> None:
        """One REQUEST FAILED line (the runner reads the last one): fixed fields only."""
        detail: dict[str, Any] = {
            "tap": TAP_NAME,
            "stream": self.name,
            "attempts": attempts,
            "seconds": round(seconds, 1),
        }
        if status is not None:
            detail["status"] = status
        if error:
            detail["error"] = error
        if status == HTTPStatus.TOO_MANY_REQUESTS:
            detail["cause"] = "quota"
        elif status is None and error and "Timeout" in error:
            detail["cause"] = "timeout"
        elif status is None:
            detail["cause"] = "connection_reset"
        elif status >= HTTPStatus.INTERNAL_SERVER_ERROR:
            detail["cause"] = "server_error"
        elif status in {HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN}:
            detail["cause"] = "permission_denied"
        else:
            detail["cause"] = "request_rejected"
        self.logger.error("REQUEST FAILED %s", json.dumps(detail, sort_keys=True))

    @override
    def validate_response(self, response: requests.Response) -> None:
        status = response.status_code
        if status in self.extra_retry_statuses or status >= HTTPStatus.INTERNAL_SERVER_ERROR:
            raise RetriableAPIError(self.response_error_message(response), response)
        if HTTPStatus.BAD_REQUEST <= status < HTTPStatus.INTERNAL_SERVER_ERROR:
            # Not retried: a refused key, a missing scope or a request Klaviyo won't serve.
            self.request_failed(status=status, error=error_code(response), attempts=1, seconds=0)
            raise FatalAPIError(self.response_error_message(response))

    @override
    def response_error_message(self, response: requests.Response) -> str:
        """Status, path and Klaviyo's error code: never the key, the query or a response body."""
        path = urlparse(response.url).path if response.url else self.path
        code = error_code(response)
        status = response.status_code
        if status == HTTPStatus.UNAUTHORIZED:
            return (
                f"401 Unauthorized: Klaviyo refused the private API key for {path}"
                f"{f' ({code})' if code else ''}; add a working key"
            )
        if status == HTTPStatus.FORBIDDEN:
            return (
                f"403 Forbidden: the Klaviyo API key lacks a scope {self.name} needs ({path}"
                f"{f', {code}' if code else ''}); use a Read-Only key, or one with every read scope"
            )
        return f"{status} {response.reason} for path {path}" + (f" ({code})" if code else "")

    # --- Children read for every parent ---------------------------------------------------------

    _unfilled_children: list[Stream] | None = None

    @property
    def unfilled_children(self) -> list[Stream]:
        """Selected descendants never read for every parent (decided once, at the first ask).

        Only an incremental parent has any: one read whole every run reads every parent anyway.
        """
        if self._unfilled_children is None:
            self._unfilled_children = (
                [
                    child
                    for child in self._selected_children()
                    if child.name not in (self.stream_state.get(CHILDREN_READ_WHOLE) or [])
                ]
                if self.replication_key
                else []
            )
            if self._unfilled_children:
                self.logger.info(
                    "%s: read from the beginning, not from its bookmark: %s never read for "
                    "every %s",
                    self.name,
                    ", ".join(child.name for child in self._unfilled_children),
                    self.name,
                )
        return self._unfilled_children

    def _selected_children(self) -> list[Stream]:
        return [child for child in self.descendent_streams if child.selected]

    @override
    def finalize_state_progress_markers(self, state: dict[str, Any] | None = None) -> None:
        """The parent is done: each selected descendant is now read for every parent."""
        if self.replication_key and not state:
            children = sorted(child.name for child in self._selected_children())
            if children:
                self.stream_state[CHILDREN_READ_WHOLE] = children
            else:
                self.stream_state.pop(CHILDREN_READ_WHOLE, None)
            # Emitted even when the parent itself isn't selected (the SDK then writes no state).
            self.state_manager.is_flushed = False
        super().finalize_state_progress_markers(state)
        if self.replication_key and not state and not self.selected:
            self._write_state_message()

    # --- Start date ------------------------------------------------------------------------------

    @override
    def get_starting_timestamp(self, context: Context | None) -> datetime | None:
        """The first sync's start: ``start_date``, or with ``start_date_events_only`` the beginning.

        With ``start_date_events_only`` only events start at ``start_date``; every other stream
        is read from the beginning on its first sync (later runs: from each bookmark). A parent
        with a child never read for every parent starts as on its first sync.
        """
        if self.replication_key and self.unfilled_children:
            # Read from the beginning: the old bookmark goes, so a sorted stream's first records
            # (older than it) are no sort error. It ends at the newest record read, as ever.
            self.get_context_state(context).pop("replication_key_value", None)
            if self.config.get("start_date_events_only") and self.name != "events":
                return None
            start = self.config.get("start_date")
            if not start:
                return None
            parsed = datetime.fromisoformat(str(start).replace("Z", "+00:00"))
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
        if (
            self.config.get("start_date_events_only")
            and self.name != "events"
            and not self.get_context_state(context).get("replication_key_value")
        ):
            return None
        return super().get_starting_timestamp(context)

    @override
    def get_new_paginator(self) -> BaseHATEOASPaginator:
        return KlaviyoPaginator()

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any]:

        if next_page_token:
            return parse_qs(next_page_token.query)

        params: dict[str, Any] = {}
        if self.replication_key:
            if start_date := self.get_starting_timestamp(context):
                filter_timestamp = start_date.isoformat()
            else:
                filter_timestamp = DEFAULT_START_DATE

            if self.is_sorted:
                params["sort"] = self.replication_key

            params["filter"] = f"greater-than({self.replication_key},{filter_timestamp})"

        if self.max_page_size:
            params["page[size]"] = self.max_page_size
        return params
