# ruff: noqa: ANN401, SLF001
"""A newly selected child stream fills on the next incremental run, though no parent changed.

Run 1 syncs the parents alone and keeps their bookmarks. Run 2 (incremental: those bookmarks)
selects the children too: the parents changed nothing since, yet every child is read for every
parent. Run 3 (the children's state now says so) reads only what changed again.
"""

from __future__ import annotations

import io
import json
import re
from contextlib import redirect_stdout
from typing import Any
from urllib.parse import parse_qs, urlparse

import requests

from tap_klaviyo.client import CHILDREN_READ_WHOLE
from tap_klaviyo.tap import TapKlaviyo

CONFIG = {
    "auth_token": "pk_secretsecretsecret",
    "revision": "2026-07-15",
    "start_date": "2026-11-01T00:00:00Z",
    "start_date_events_only": True,
}
STAMP = "2026-11-02T00:00:00+00:00"  # every parent's last change: before run 2

PARENTS = {"campaigns", "flows", "profiles", "forms"}
CHILDREN = {
    "campaign_lists",
    "campaign_messages",
    "flow_actions",
    "flow_messages",
    "global_exclusions",
    "form_versions",
}
GREATER_THAN = re.compile(r"greater-than\((\w+),([^)]+)\)")


def _routes() -> dict[str, list[dict[str, Any]]]:
    return {
        "/campaigns": [
            {
                "type": "campaign",
                "id": "C1",
                "attributes": {
                    "updated_at": STAMP,
                    "audiences": {"included": ["L1"], "excluded": []},
                },
            }
        ],
        "/campaigns/C1/campaign-messages": [
            {"type": "campaign-message", "id": "M1", "attributes": {"definition": {}}}
        ],
        "/flows": [{"type": "flow", "id": "F1", "attributes": {"updated": STAMP}}],
        "/flows/F1/flow-actions": [
            {
                "type": "flow-action",
                "id": "A1",
                "attributes": {"definition": {"type": "send-email", "data": {}}},
            }
        ],
        "/flow-actions/A1/flow-messages": [
            {"type": "flow-message", "id": "FM1", "attributes": {"definition": {}}}
        ],
        "/profiles": [
            {
                "type": "profile",
                "id": "P1",
                "attributes": {
                    "updated": STAMP,
                    "subscriptions": {
                        "email": {
                            "marketing": {
                                "suppression": [{"reason": "HARD_BOUNCE", "timestamp": STAMP}]
                            }
                        }
                    },
                },
            },
            {"type": "profile", "id": "P2", "attributes": {"updated": STAMP}},
        ],
        "/forms": [{"type": "form", "id": "FO1", "attributes": {"updated_at": STAMP}}],
        "/forms/FO1/form-versions": [{"type": "form-version", "id": "V1", "attributes": {}}],
    }


class _Klaviyo(requests.Session):
    """Answers by path, honouring the greater-than filter on the replication key."""

    def __init__(self, routes: dict[str, list[dict[str, Any]]]) -> None:
        super().__init__()
        self.routes = routes
        self.sent: list[str] = []

    def send(self, request: requests.PreparedRequest, **_: Any) -> requests.Response:
        url = str(request.url)
        self.sent.append(url)
        path = urlparse(url).path.removeprefix("/api").rstrip("/")
        rows = self.routes.get(path, [])
        for value in parse_qs(urlparse(url).query).get("filter", []):
            for key, since in GREATER_THAN.findall(value):
                rows = [r for r in rows if r["attributes"].get(key, "") > since]
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({"data": rows}).encode()
        response.url = url
        return response


def _run(
    selected: set[str], state: dict[str, Any] | None
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any], _Klaviyo]:
    """One run (sync_all) of the selected streams from state: records, final state, requests."""
    tap = TapKlaviyo(config=CONFIG, state=state or {}, validate_config=False)
    session = _Klaviyo(_routes())
    for name, stream in tap.streams.items():
        stream._requests_session = session  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
        stream.selected = name in selected
    out = io.StringIO()
    with redirect_stdout(out):
        tap.sync_all()
    records: dict[str, list[dict[str, Any]]] = {}
    final: dict[str, Any] = {}
    for line in out.getvalue().splitlines():
        message = json.loads(line)
        if message["type"] == "RECORD":
            records.setdefault(message["stream"], []).append(message["record"])
        elif message["type"] == "STATE":
            final = message["value"]
    return records, final, session


def _counts(records: dict[str, list[dict[str, Any]]], names: set[str]) -> dict[str, int]:
    return {name: len(records.get(name, [])) for name in sorted(names)}


EVERY_CHILD = {
    "campaign_lists": 3,  # the campaign once per channel partition
    "campaign_messages": 3,
    "flow_actions": 1,
    "flow_messages": 1,
    "global_exclusions": 1,
    "form_versions": 1,
}


def assert_children_read_whole(state: dict[str, Any]) -> None:
    marks = state["bookmarks"]
    assert marks["campaigns"][CHILDREN_READ_WHOLE] == ["campaign_lists", "campaign_messages"]
    assert marks["flows"][CHILDREN_READ_WHOLE] == ["flow_actions", "flow_messages"]
    assert marks["profiles"][CHILDREN_READ_WHOLE] == ["global_exclusions"]
    assert marks["forms"][CHILDREN_READ_WHOLE] == ["form_versions"]


def test_new_children_fill_on_an_incremental_run_with_no_parent_changes() -> None:
    # Run 1: the parents alone; their bookmarks are the newest change.
    records, state, _ = _run(PARENTS, None)
    assert _counts(records, PARENTS) == {"campaigns": 3, "flows": 1, "forms": 1, "profiles": 2}
    assert state["bookmarks"]["flows"]["replication_key_value"] == STAMP

    # The same parents again: nothing changed, nothing read.
    records, state, _ = _run(PARENTS, state)
    assert not records

    # Run 2: the children selected. No parent changed, yet each child is read for every parent.
    records, state, _ = _run(PARENTS | CHILDREN, state)
    assert _counts(records, CHILDREN) == EVERY_CHILD
    assert {r["profile_id"] for r in records["global_exclusions"]} == {"P1"}
    assert_children_read_whole(state)
    # The parents' bookmarks are where they were.
    assert state["bookmarks"]["flows"]["replication_key_value"] == STAMP
    assert state["bookmarks"]["profiles"]["replication_key_value"] == STAMP

    # Run 3: the children know they are whole; the parents read from their bookmarks again.
    records, state, session = _run(PARENTS | CHILDREN, state)
    assert not records
    assert not [u for u in session.sent if "flow-actions" in u or "campaign-messages" in u]


def test_a_child_without_rows_is_still_read_whole_only_once() -> None:
    # No profile is suppressed: global_exclusions never gets a row (nor a SCHEMA message).
    routes = _routes()
    routes["/profiles"] = [routes["/profiles"][1]]
    selected = {"profiles", "global_exclusions"}
    states: list[dict[str, Any]] = []
    state: dict[str, Any] = {}
    sent: list[list[str]] = []
    for _ in range(3):
        tap = TapKlaviyo(config=CONFIG, state=state, validate_config=False)
        session = _Klaviyo(routes)
        for name, stream in tap.streams.items():
            stream._requests_session = session  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
            stream.selected = name in selected
        out = io.StringIO()
        with redirect_stdout(out):
            tap.sync_all()
        state = next(
            json.loads(line)["value"]
            for line in reversed(out.getvalue().splitlines())
            if json.loads(line)["type"] == "STATE"
        )
        states.append(state)
        sent.append(session.sent)
    assert states[0]["bookmarks"]["profiles"][CHILDREN_READ_WHOLE] == ["global_exclusions"]
    # Runs 2 and 3 read from the bookmark, not from the beginning.
    for urls in sent[1:]:
        assert "greater-than(updated," + STAMP in parse_qs(urlparse(urls[0]).query)["filter"][0]


def test_a_child_selected_again_is_read_whole_again() -> None:
    _, state, _ = _run(PARENTS | CHILDREN, None)
    _, state, _ = _run(PARENTS, state)
    assert CHILDREN_READ_WHOLE not in state["bookmarks"]["flows"]
    records, _, _ = _run(PARENTS | {"flow_actions"}, state)
    assert len(records["flow_actions"]) == 1


def test_children_alone_fill_though_their_parents_are_not_selected() -> None:
    _, state, _ = _run(PARENTS, None)
    records, state, _ = _run(CHILDREN, state)
    assert _counts(records, CHILDREN) == EVERY_CHILD
    assert not set(records) & PARENTS
    assert_children_read_whole(state)


def test_a_parent_changed_since_its_bookmark_is_read_with_its_children() -> None:
    _, state, _ = _run(PARENTS | CHILDREN, None)
    # The flow changes after run 1's bookmark: run 2 reads it and its actions and messages.
    routes = _routes()
    routes["/flows"][0]["attributes"]["updated"] = "2026-11-20T00:00:00+00:00"
    tap = TapKlaviyo(config=CONFIG, state=state, validate_config=False)
    session = _Klaviyo(routes)
    for name, stream in tap.streams.items():
        stream._requests_session = session  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
        stream.selected = name in PARENTS | CHILDREN
    out = io.StringIO()
    with redirect_stdout(out):
        tap.sync_all()
    streams = [
        json.loads(line)["stream"]
        for line in out.getvalue().splitlines()
        if json.loads(line)["type"] == "RECORD"
    ]
    assert sorted(set(streams)) == ["flow_actions", "flow_messages", "flows"]
