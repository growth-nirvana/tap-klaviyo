# ruff: noqa: PLR2004, PT018, ANN401, ARG001
"""The `aria` branch: User-Agent, Retry-After, refused keys, lists read whole, start_date."""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING, Any

import pytest
import requests
from singer_sdk.exceptions import FatalAPIError, RetriableAPIError

from tap_klaviyo import client
from tap_klaviyo.streams import (
    CampaignsStream,
    EventsStream,
    ListPersonStream,
    ListsStream,
    ProfilesStream,
)
from tap_klaviyo.tap import TapKlaviyo

if TYPE_CHECKING:
    from tap_klaviyo.client import KlaviyoStream

KEY = "pk_secretsecretsecret"
CONFIG = {
    "auth_token": KEY,
    "revision": "2026-07-15",
    "start_date": "2026-10-01T00:00:00Z",
}


def _response(
    status: int, body: dict[str, Any] | None = None, headers: dict[str, str] | None = None
) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response.reason = {
        200: "OK",
        401: "Unauthorized",
        403: "Forbidden",
        429: "Too Many Requests",
        503: "Service Unavailable",
    }.get(status, "")
    response._content = json.dumps(body or {}).encode()  # noqa: SLF001
    response.headers.update(headers or {})
    response.url = "https://a.klaviyo.com/api/profiles?page%5Bsize%5D=100"
    return response


class _Session(requests.Session):
    def __init__(self, responses: list[requests.Response]) -> None:
        super().__init__()
        self.responses = responses
        self.sent: list[requests.PreparedRequest] = []

    def send(self, request: requests.PreparedRequest, **_: Any) -> requests.Response:
        self.sent.append(request)
        return self.responses.pop(0)


@pytest.fixture
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    slept: list[float] = []
    monkeypatch.setattr("backoff._sync.time.sleep", slept.append)
    return slept


def _stream(
    cls: type[KlaviyoStream] = ProfilesStream,
    config: dict[str, Any] | None = None,
    responses: list[requests.Response] | None = None,
) -> Any:
    tap = TapKlaviyo(config=config or CONFIG, validate_config=False)
    stream = cls(tap=tap)
    stream._requests_session = _Session(responses or [])
    return stream


def _send(stream: Any) -> requests.Response:
    prepared = stream.prepare_request(None, None)
    response: requests.Response = stream.request_decorator(stream._request)(prepared, None)  # noqa: SLF001
    return response


def test_user_agent_and_revision_on_every_request(waits: list[float]) -> None:
    stream = _stream(responses=[_response(200, {"data": []})])
    _send(stream)
    sent = stream.requests_session.sent[0]
    assert sent.headers["User-Agent"] == "aria-singer-taps (tap-klaviyo)"
    assert sent.headers["revision"] == "2026-07-15"
    assert sent.headers["Authorization"] == f"Klaviyo-API-Key {KEY}"
    custom = _stream(config={**CONFIG, "user_agent": "someone else"}, responses=[_response(200)])
    _send(custom)
    assert custom.requests_session.sent[0].headers["User-Agent"] == "someone else"


def test_a_429_waits_what_retry_after_asks(waits: list[float]) -> None:
    stream = _stream(
        responses=[
            _response(429, {"errors": [{"code": "throttled"}]}, {"Retry-After": "37"}),
            _response(429, {}, {"Retry-After": "2"}),
            _response(200, {"data": []}),
        ],
    )
    assert _send(stream).status_code == 200
    assert len(waits) == 2
    assert 38 <= waits[0] <= 38 * 1.1 and 3 <= waits[1] <= 3 * 1.1


def test_without_retry_after_backs_off_and_gives_up_with_one_line(
    waits: list[float], caplog: pytest.LogCaptureFixture
) -> None:
    stream = _stream(responses=[_response(503) for _ in range(client.MAX_TRIES)])
    with caplog.at_level(logging.ERROR), pytest.raises(RetriableAPIError):
        _send(stream)
    assert len(waits) == client.MAX_TRIES - 1
    for wait, base in zip(waits, [2, 4, 8, 16, 32, 60, 60], strict=True):
        assert base <= wait <= base * 1.1
    failed = [r.getMessage() for r in caplog.records if "REQUEST FAILED" in r.getMessage()]
    assert len(failed) == 1
    detail = json.loads(failed[0].split("REQUEST FAILED ", 1)[1])
    assert (
        detail["status"] == 503
        and detail["cause"] == "server_error"
        and detail["attempts"] == client.MAX_TRIES
    )
    assert detail["stream"] == "profiles" and detail["tap"] == "tap-klaviyo"


@pytest.mark.parametrize(("status", "said"), [(401, "401 Unauthorized"), (403, "403 Forbidden")])
def test_a_refused_key_fails_at_once_without_the_key(
    status: int, said: str, waits: list[float], caplog: pytest.LogCaptureFixture
) -> None:
    body = {
        "errors": [
            {
                "code": "not_authenticated" if status == 401 else "permission_denied",
                "detail": "Incorrect authentication credentials.",
            }
        ]
    }
    stream = _stream(responses=[_response(status, body)])
    with caplog.at_level(logging.ERROR), pytest.raises(FatalAPIError) as refused:
        _send(stream)
    assert waits == []
    assert said in str(refused.value) and KEY not in str(refused.value)
    assert "page" not in str(refused.value)  # the query isn't repeated
    assert KEY not in caplog.text
    detail = json.loads(caplog.text.split("REQUEST FAILED ", 1)[1].splitlines()[0])
    assert detail["status"] == status and detail["cause"] == "permission_denied"
    assert detail["error"] == body["errors"][0]["code"]


def test_lists_are_read_whole_so_every_list_s_members_are_read() -> None:
    lists = _stream(ListsStream)
    assert lists.replication_key is None
    assert "filter" not in lists.get_url_params(None, None)
    members = _stream(ListPersonStream)
    assert members.parent_stream_type is ListsStream
    assert members.get_url_params({"list_id": "Xy12"}, None)["page[size]"] == 100


def _params(stream: Any, context: dict[str, Any] | None = None) -> dict[str, Any]:
    # As in a sync: the SDK writes the starting value (bookmark or start_date) first.
    stream._write_starting_replication_value(context)  # noqa: SLF001
    params: dict[str, Any] = stream.get_url_params(context, None)
    return params


def test_start_date_events_only() -> None:
    config = {**CONFIG, "start_date_events_only": True}
    assert "greater-than(datetime,2026-10-01" in _params(_stream(EventsStream, config))["filter"]
    assert client.DEFAULT_START_DATE in _params(_stream(ProfilesStream, config))["filter"]
    context = {"filter": "equals(messages.channel,'email')"}
    assert client.DEFAULT_START_DATE in _params(_stream(CampaignsStream, config), context)["filter"]
    # A bookmark wins for every stream.
    profiles = _stream(ProfilesStream, config)
    profiles.get_context_state(None).update(
        replication_key="updated", replication_key_value="2026-11-20T08:00:00+00:00"
    )
    assert "greater-than(updated,2026-11-20T08:00:00" in _params(profiles)["filter"]
    # Without the flag, start_date applies to every stream (upstream's behavior).
    assert "greater-than(updated,2026-10-01" in _params(_stream(ProfilesStream))["filter"]


def test_retry_after_parsing() -> None:
    assert client.retry_after_seconds(_response(429, headers={"Retry-After": "12"})) == 12
    assert (
        client.retry_after_seconds(_response(429, headers={"Retry-After": "9999"}))
        == client.MAX_RETRY_AFTER_SECONDS
    )
    assert client.retry_after_seconds(_response(429, headers={"Retry-After": "soon"})) is None
    assert client.retry_after_seconds(_response(429)) is None
    assert client.retry_after_seconds(None) is None
