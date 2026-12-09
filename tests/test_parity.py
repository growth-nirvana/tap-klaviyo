# ruff: noqa: PLR2004, ANN401, SLF001, PT018
"""Fivetran parity: flat event columns and the streams Fivetran's Klaviyo schema has."""

from __future__ import annotations

import io
import json
from contextlib import redirect_stdout
from typing import Any
from urllib.parse import parse_qs, urlparse

import requests

from tap_klaviyo import streams
from tap_klaviyo.tap import TapKlaviyo

CONFIG = {
    "auth_token": "pk_secretsecretsecret",
    "revision": "2026-07-15",
    "start_date": "2026-11-01T00:00:00Z",
    "start_date_events_only": True,
}

NEW_STREAMS = {
    "accounts",
    "campaign_lists",
    "campaign_messages",
    "flow_actions",
    "flow_messages",
    "forms",
    "form_versions",
    "tag_groups",
    "tags",
    "segment_profiles",
    "global_exclusions",
}


class _Routes(requests.Session):
    """Answers each request by its path; every page is the last one."""

    def __init__(self, routes: dict[str, dict[str, Any]]) -> None:
        super().__init__()
        self.routes = routes
        self.sent: list[str] = []

    def send(self, request: requests.PreparedRequest, **_: Any) -> requests.Response:
        self.sent.append(str(request.url))
        path = urlparse(str(request.url)).path.removeprefix("/api")
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(self.routes.get(path, {"data": []})).encode()
        response.url = str(request.url)
        return response


def _tap(routes: dict[str, dict[str, Any]], selected: set[str]) -> tuple[TapKlaviyo, _Routes]:
    tap = TapKlaviyo(config=CONFIG, validate_config=False)
    session = _Routes(routes)
    for name, stream in tap.streams.items():
        stream._requests_session = session  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
        stream.selected = name in selected
    return tap, session


def _sync(tap: TapKlaviyo, *names: str) -> dict[str, list[dict[str, Any]]]:
    out = io.StringIO()
    with redirect_stdout(out):
        for name in names:
            tap.streams[name].sync()
    records: dict[str, list[dict[str, Any]]] = {}
    for line in out.getvalue().splitlines():
        message = json.loads(line)
        if message["type"] == "RECORD":
            records.setdefault(message["stream"], []).append(message["record"])
    return records


def _query(url: str) -> dict[str, list[str]]:
    return parse_qs(urlparse(url).query)


def test_every_new_stream_is_discovered_with_a_schema() -> None:
    tap = TapKlaviyo(config=CONFIG, validate_config=False)
    assert set(tap.streams) >= NEW_STREAMS
    for name in NEW_STREAMS:
        assert tap.streams[name].schema["properties"], name


def test_events_carry_flat_ids_and_their_properties_as_json() -> None:
    page = {
        "data": [
            {
                "type": "event",
                "id": "ev1",
                "attributes": {
                    "datetime": "2026-11-03T10:00:00+00:00",
                    "timestamp": 1793700000,
                    "uuid": "u1",
                    "event_properties": {"$flow": "YiKere", "$message": "Ve2Zvx", "Subject": "Hi"},
                },
                "relationships": {
                    "metric": {"data": {"type": "metric", "id": "XNYnzM"}},
                    "profile": {"data": {"type": "profile", "id": "01P"}},
                },
            },
            {
                "type": "event",
                "id": "ev2",
                "attributes": {
                    "datetime": "2026-11-03T11:00:00+00:00",
                    "event_properties": {"$message": "CAMP1", "$variation": "V1", "$value": 12.5},
                },
                "relationships": {"metric": {"data": {"type": "metric", "id": "RNFFrH"}}},
            },
        ],
        "included": [
            {"type": "metric", "id": "XNYnzM", "attributes": {"name": "Opened Email"}},
            {"type": "metric", "id": "RNFFrH", "attributes": {"name": "Received Email"}},
        ],
    }
    tap, session = _tap({"/events": page}, {"events"})
    rows = _sync(tap, "events")["events"]
    query = _query(session.sent[0])
    assert query["include"] == ["attributions,metric"] and query["fields[metric]"] == ["name"]
    flow, campaign = rows
    assert flow["metric_id"] == "XNYnzM" and flow["metric_name"] == "Opened Email"
    assert flow["profile_id"] == "01P"
    assert (flow["flow_id"], flow["flow_message_id"], flow["campaign_id"]) == (
        "YiKere",
        "Ve2Zvx",
        None,
    )
    assert json.loads(flow["event_properties"])["$flow"] == "YiKere"
    assert "event_properties" not in flow["attributes"]
    assert (campaign["flow_id"], campaign["flow_message_id"], campaign["campaign_id"]) == (
        None,
        None,
        "CAMP1",
    )
    assert campaign["variation_id"] == "V1" and campaign["metric_name"] == "Received Email"
    assert json.loads(campaign["event_properties"])["$value"] == 12.5


def test_campaign_lists_and_messages_come_with_each_campaign() -> None:
    campaigns = {
        "data": [
            {
                "type": "campaign",
                "id": "C1",
                "attributes": {
                    "name": "Launch",
                    "updated_at": "2026-11-02T00:00:00+00:00",
                    "audiences": {"included": ["L1", "S1"], "excluded": ["L9"]},
                },
            }
        ]
    }
    messages = {
        "data": [
            {
                "type": "campaign-message",
                "id": "M1",
                "attributes": {
                    "definition": {
                        "channel": "email",
                        "label": "Launch A",
                        "content": {"subject": "Hello", "from_email": "a@b.co"},
                    },
                    "send_times": [{"datetime": "2026-11-05T15:00:00+00:00", "is_local": False}],
                    "created_at": "2026-11-01T00:00:00+00:00",
                    "updated_at": "2026-11-02T00:00:00+00:00",
                },
                "relationships": {
                    "campaign": {"data": {"type": "campaign", "id": "C1"}},
                    "template": {"data": {"type": "template", "id": "T1"}},
                },
            }
        ]
    }
    tap, session = _tap(
        {"/campaigns": campaigns, "/campaigns/C1/campaign-messages": messages},
        {"campaigns", "campaign_lists", "campaign_messages"},
    )
    records = _sync(tap, "campaigns")
    assert sorted(
        (r["campaign_id"], r["list_id"], r["list_included_or_excluded"])
        for r in records["campaign_lists"]
    ) == sorted([("C1", "L1", "included"), ("C1", "L9", "excluded"), ("C1", "S1", "included")] * 3)
    # (three channel partitions here each return the same campaign)
    message = records["campaign_messages"][0]
    assert message["campaign_id"] == "C1" and message["template_id"] == "T1"
    assert message["channel"] == "email" and message["content_subject"] == "Hello"
    assert json.loads(message["send_times"])[0]["is_local"] is False
    assert "attributes" not in message
    sent = [u for u in session.sent if "campaign-messages" in u]
    assert _query(sent[0])["include"] == ["template"]


def test_flow_messages_are_read_only_for_actions_that_send() -> None:
    flows = {
        "data": [
            {"type": "flow", "id": "F1", "attributes": {"updated": "2026-11-02T00:00:00+00:00"}}
        ]
    }
    actions = {
        "data": [
            {
                "type": "flow-action",
                "id": "A1",
                "attributes": {
                    "definition": {"type": "send-email", "data": {"status": "live", "message": {}}},
                    "created": "2026-11-01T00:00:00+00:00",
                    "updated": "2026-11-02T00:00:00+00:00",
                },
                "relationships": {
                    "flow-messages": {"data": [{"type": "flow-message", "id": "Ve2Zvx"}]}
                },
            },
            {
                "type": "flow-action",
                "id": "A2",
                "attributes": {
                    "definition": {"type": "time-delay", "data": {"unit": "days", "value": 1}}
                },
            },
        ]
    }
    message = {
        "data": [
            {
                "type": "flow-message",
                "id": "Ve2Zvx",
                "attributes": {
                    "channel": "email",
                    "definition": {
                        "name": "Welcome",
                        "subject_line": "You're on the list",
                        "template_id": "T7",
                    },
                    "created": "2026-11-01T00:00:00+00:00",
                    "updated": "2026-11-02T00:00:00+00:00",
                },
            }
        ]
    }
    tap, session = _tap(
        {
            "/flows": flows,
            "/flows/F1/flow-actions": actions,
            "/flow-actions/A1/flow-messages": message,
        },
        {"flows", "flow_actions", "flow_messages"},
    )
    records = _sync(tap, "flows")
    assert [
        (a["id"], a["flow_id"], a["action_type"], a["status"]) for a in records["flow_actions"]
    ] == [
        ("A1", "F1", "send-email", "live"),
        ("A2", "F1", "time-delay", None),
    ]
    assert json.loads(records["flow_actions"][1]["definition"])["data"]["unit"] == "days"
    (flow_message,) = records["flow_messages"]
    assert (
        flow_message["flow_id"],
        flow_message["flow_action_id"],
        flow_message["template_id"],
    ) == (
        "F1",
        "A1",
        "T7",
    )
    assert (
        flow_message["name"] == "Welcome"
        and flow_message["content_subject"] == "You're on the list"
    )
    assert not [u for u in session.sent if "/flow-actions/A2/" in u]


def test_global_exclusions_come_from_the_profiles_read() -> None:
    profiles = {
        "data": [
            {
                "type": "profile",
                "id": f"P{i}",
                "attributes": {
                    "updated": f"2026-11-02T00:00:{i:02d}+00:00",
                    "subscriptions": {
                        "email": {
                            "marketing": {
                                "suppression": [
                                    {
                                        "reason": "UNSUBSCRIBE",
                                        "timestamp": "2026-11-01T00:00:00+00:00",
                                    }
                                ]
                                if i % 2
                                else []
                            }
                        }
                    },
                },
            }
            for i in range(5)
        ]
    }
    tap, session = _tap({"/profiles": profiles}, {"profiles", "global_exclusions"})
    records = _sync(tap, "profiles")
    assert len(records["profiles"]) == 5
    assert sorted(r["profile_id"] for r in records["global_exclusions"]) == ["P1", "P3"]
    assert records["global_exclusions"][0]["reason"] == "UNSUBSCRIBE"
    assert _query(session.sent[0])["additional-fields[profile]"] == [
        "subscriptions,predictive_analytics"
    ]
    # Only the exclusions selected: profiles are read once, not emitted.
    tap, session = _tap({"/profiles": profiles}, {"global_exclusions"})
    records = _sync(tap, "profiles")
    assert "profiles" not in records and len(records["global_exclusions"]) == 2
    assert len(session.sent) == 1


def test_global_exclusions_are_handed_over_in_batches(monkeypatch: Any) -> None:
    monkeypatch.setattr(streams, "DERIVED_BATCH", 2)
    profile = {
        "attributes": {
            "subscriptions": {
                "email": {
                    "marketing": {"suppression": [{"reason": "HARD_BOUNCE", "timestamp": None}]}
                }
            }
        }
    }
    profiles = {
        "data": [
            {
                **profile,
                "type": "profile",
                "id": f"P{i}",
                "attributes": {**profile["attributes"], "updated": "2026-11-02T00:00:00+00:00"},
            }
            for i in range(5)
        ]
    }
    tap, _ = _tap({"/profiles": profiles}, {"global_exclusions"})
    assert len(_sync(tap, "profiles")["global_exclusions"]) == 5


def test_segments_are_read_whole_with_their_members() -> None:
    segments = {
        "data": [
            {"type": "segment", "id": "S1", "attributes": {"updated": "2026-01-01T00:00:00+00:00"}}
        ]
    }
    members = {"data": [{"type": "profile", "id": "P1"}, {"type": "profile", "id": "P2"}]}
    tap, session = _tap(
        {"/segments": segments, "/segments/S1/relationships/profiles": members},
        {"segments", "segment_profiles"},
    )
    records = _sync(tap, "segments")
    assert tap.streams["segments"].replication_key is None
    assert "filter" not in _query(session.sent[0])
    assert records["segment_profiles"] == [
        {"segment_id": "S1", "profile_id": "P1"},
        {"segment_id": "S1", "profile_id": "P2"},
    ]
    assert _query(session.sent[1])["page[size]"] == ["100"]


def test_forms_are_incremental_and_bring_their_versions() -> None:
    forms = {
        "data": [
            {
                "type": "form",
                "id": "FM1",
                "attributes": {
                    "name": "Popup",
                    "status": "live",
                    "ab_test": True,
                    "updated_at": "2026-11-03T00:00:00+00:00",
                },
            }
        ]
    }
    versions = {
        "data": [
            {
                "type": "form-version",
                "id": "123",
                "attributes": {
                    "form_type": "popup",
                    "status": "live",
                    "ab_test": {"variation_name": "B"},
                },
            }
        ]
    }
    tap, session = _tap(
        {"/forms": forms, "/forms/FM1/form-versions": versions}, {"forms", "form_versions"}
    )
    records = _sync(tap, "forms")
    query = _query(session.sent[0])
    assert query["filter"][0].startswith("greater-than(updated_at,") and query["sort"] == [
        "updated_at"
    ]
    assert records["forms"][0]["ab_test"] is True
    assert records["form_versions"][0] | {} == {
        "id": "123",
        "type": "form-version",
        "form_id": "FM1",
        "form_type": "popup",
        "variation_name": None,
        "ab_test_variation_name": "B",
        "status": "live",
        "created_at": None,
        "updated_at": None,
    }


def test_tags_accounts_and_tag_groups() -> None:
    routes = {
        "/tags": {
            "data": [
                {
                    "type": "tag",
                    "id": "t1",
                    "attributes": {"name": "VIP"},
                    "relationships": {"tag-group": {"data": {"type": "tag-group", "id": "g1"}}},
                }
            ]
        },
        "/tag-groups": {
            "data": [
                {
                    "type": "tag-group",
                    "id": "g1",
                    "attributes": {"name": "Default", "exclusive": False, "default": True},
                }
            ]
        },
        "/accounts": {
            "data": [
                {
                    "type": "account",
                    "id": "AbC123",
                    "attributes": {
                        "timezone": "America/Denver",
                        "contact_information": {"organization_name": "NATLEAN"},
                    },
                }
            ]
        },
    }
    tap, session = _tap(routes, {"tags", "tag_groups", "accounts"})
    records = _sync(tap, "tags", "tag_groups", "accounts")
    assert records["tags"] == [{"id": "t1", "type": "tag", "name": "VIP", "tag_group_id": "g1"}]
    assert records["tag_groups"][0]["default"] is True
    assert (
        records["accounts"][0]["attributes"]["contact_information"]["organization_name"]
        == "NATLEAN"
    )
    assert _query(session.sent[0])["include"] == ["tag-group"]
