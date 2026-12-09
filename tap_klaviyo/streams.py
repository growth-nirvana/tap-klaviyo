"""Stream type classes for tap-klaviyo."""

from __future__ import annotations

import json
import sys
from datetime import datetime, time, timedelta, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import parse_qsl
from zoneinfo import ZoneInfo

from singer_sdk import StreamSchema

from tap_klaviyo.client import DEFAULT_START_DATE, SCHEMAS_DIR, KlaviyoStream

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from urllib.parse import ParseResult

    import requests
    from singer_sdk import Tap
    from singer_sdk.helpers.types import Context, Record

# Event record field -> relationship name on Klaviyo's attribution object.
ATTRIBUTION_RELATIONSHIPS = {
    "attributed_campaign_id": "campaign",
    "attributed_flow_id": "flow",
    "attributed_flow_message_id": "flow-message",
    "attributed_event_id": "attributed-event",  # the open/click the order is credited to
}

# Rows of a child stream read from its parent's records (no request of its own) are handed over
# in batches of this many: one child sync (one SCHEMA message, one log line) per batch.
DERIVED_BATCH = 1000


def relationship_id(row: Mapping[str, Any], name: str) -> str | None:
    """The id a JSON:API to-one relationship points at (``relationships.<name>.data.id``)."""
    rels = row.get("relationships")
    if not isinstance(rels, dict):
        return None
    data = (rels.get(name) or {}).get("data") if isinstance(rels.get(name), dict) else None
    if isinstance(data, dict) and data.get("id") is not None:
        return str(data["id"])
    return None


def relationship_ids(row: Mapping[str, Any], name: str) -> list[str]:
    """The ids a JSON:API to-many relationship lists (``relationships.<name>.data[].id``)."""
    rels = row.get("relationships")
    rel = rels.get(name) if isinstance(rels, dict) else None
    data = rel.get("data") if isinstance(rel, dict) else None
    if not isinstance(data, list):
        return []
    return [str(item["id"]) for item in data if isinstance(item, dict) and item.get("id")]


def json_text(value: Any) -> str | None:  # noqa: ANN401
    """A nested value as JSON text (the loader keeps it as is; the warehouse reads it as JSON).

    Keys stay as Klaviyo sends them ($flow, $value): a nested object would have them renamed.
    """
    if value is None:
        return None
    return json.dumps(value, default=_json_default, sort_keys=True, ensure_ascii=False)


def _json_default(value: Any) -> Any:  # noqa: ANN401
    # The SDK reads numbers as Decimal: written back as numbers, not text.
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return str(value)


def _text(value: Any) -> str | None:  # noqa: ANN401
    if value is None or value == "":
        return None
    return str(value)


class UnpartitionedChildStream(KlaviyoStream):
    """A child stream whose state isn't split by its parent's context.

    One state, no bookmarks per campaign, flow or form: these children are read whole for each
    parent.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401
        """Initialize, with state not partitioned by context."""
        super().__init__(*args, **kwargs)
        self.state_partitioning_keys = []


class DerivedChildStream(UnpartitionedChildStream):
    """A child stream whose rows come from its parent's records (no request of its own).

    The parent hands rows over in batches (``hand_over``), then syncs its children with a small
    context (``{"batch": n}``): the rows never go into a context, which the SDK logs with every
    metric.
    """

    _handed: list[dict[str, Any]] | None = None

    def hand_over(self, rows: list[dict[str, Any]]) -> None:
        self._handed = rows

    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:  # noqa: ARG002
        rows, self._handed = self._handed or [], None
        yield from rows


def _get_report_config_list_value(config: Mapping[str, Any], key: str) -> list[dict[str, Any]]:
    value = config.get(key, [])
    if value is None:
        return []
    if isinstance(value, list):
        if all(isinstance(item, dict) for item in value):
            return value
        msg = f"Expected all '{key}' items to be objects."
        raise TypeError(msg)
    msg = f"Expected '{key}' to be an array of objects."
    raise TypeError(msg)


class EventsStream(KlaviyoStream):
    """Define custom stream."""

    name = "events"
    path = "/events"
    primary_keys = ["id"]
    replication_key = "datetime"

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        attributes = row.get("attributes") or {}
        row["datetime"] = attributes["datetime"]
        row["metric_id"] = relationship_id(row, "metric")
        row["profile_id"] = relationship_id(row, "profile")
        # Event properties as JSON text in their own column (Klaviyo's keys, $flow and all).
        properties = attributes.pop("event_properties", None)
        row["event_properties"] = json_text(properties)
        properties = properties if isinstance(properties, dict) else {}
        # The message the event is about (Fivetran's semantics): a flow's message carries $flow
        # and $message (the flow message); a campaign's carries $message (the campaign).
        flow = _text(properties.get("$flow"))
        message = _text(properties.get("$message"))
        row["flow_id"] = flow
        row["flow_message_id"] = message if flow else None
        row["campaign_id"] = None if flow else message
        row["variation_id"] = _text(properties.get("$variation"))
        return row

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any]:
        params = super().get_url_params(context, next_page_token)
        # The next-page link already carries the query, so only set this on page 1.
        if not next_page_token:
            params["include"] = "attributions,metric"
            params["fields[metric]"] = "name"
        return params

    @override
    def parse_response(self, response: requests.Response) -> Iterable[dict[str, Any]]:
        """Copy each event's attribution (from `included`) onto the event record."""
        # An attribution has the same id as its event; its relationships name the
        # campaign, or the flow and flow message, the order is attributed to.
        included = response.json().get("included", [])
        attributions = {
            (a.get("relationships", {}).get("event", {}).get("data") or {}).get("id"): a
            for a in included
            if a.get("type") == "attribution"
        }
        # The metric's name (the event's type, e.g. "Opened Email"), from `included`.
        metric_names = {
            m.get("id"): (m.get("attributes") or {}).get("name")
            for m in included
            if m.get("type") == "metric"
        }
        for row in super().parse_response(response):
            rels = attributions.get(row["id"], {}).get("relationships", {})
            for field, rel in ATTRIBUTION_RELATIONSHIPS.items():
                row[field] = (rels.get(rel, {}).get("data") or {}).get("id")
            row["metric_name"] = metric_names.get(relationship_id(row, "metric"))
            yield row

    @override
    @property
    def is_sorted(self) -> bool:
        return True


class CampaignsStream(KlaviyoStream):
    """Define custom stream."""

    name = "campaigns"
    path = "/campaigns"
    primary_keys = ["id"]
    replication_key = "updated_at"

    @override
    @property
    def partitions(self) -> list[dict[str, Any]] | None:
        return [
            {
                "filter": "equals(messages.channel,'email')",
            },
            {
                "filter": "equals(messages.channel,'sms')",
            },
            {
                "filter": "equals(messages.channel,'mobile_push')",
            },
        ]

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any]:
        url_params = super().get_url_params(context, next_page_token)

        # Apply channel filters only for the first page; subsequent pages already have the
        # correct filter encoded in the next-page URL returned by Klaviyo's HATEOAS links.
        if context and not next_page_token:
            parent_filter = url_params["filter"]
            url_params["filter"] = f"and({parent_filter},{context['filter']})"

        return url_params

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated_at"] = row["attributes"]["updated_at"]
        return row

    @override
    def get_child_context(self, record: Record, context: Context | None) -> Context | None:
        # A fresh context: not the channel partition's filter.
        audiences = (record.get("attributes") or {}).get("audiences")
        return {
            "campaign_id": record["id"],
            "audiences": audiences if isinstance(audiences, dict) else {},
        }

    @override
    @property
    def is_sorted(self) -> bool:
        # https://github.com/MeltanoLabs/tap-klaviyo/issues/156#issuecomment-4099218378
        return False


class ProfilesStream(KlaviyoStream):
    """Define custom stream."""

    name = "profiles"
    path = "/profiles"
    primary_keys = ["id"]
    replication_key = "updated"
    max_page_size = 100

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any]:
        params = super().get_url_params(context, next_page_token)
        # Without this, attributes.subscriptions (email/sms consent) comes back null.
        # The next-page link already carries it, so only set it on page 1.
        if not next_page_token:
            params["additional-fields[profile]"] = "subscriptions,predictive_analytics"
        return params

    def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401
        """Initialize, with no global exclusions held yet."""
        super().__init__(*args, **kwargs)
        self._exclusions: list[dict[str, Any]] = []
        self._exclusion_batches = 0

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]
        if any(child.selected for child in self.child_streams):
            self._exclusions.extend(global_exclusions(row))
        return row

    def _take_exclusions(self) -> list[dict[str, Any]]:
        rows, self._exclusions = self._exclusions, []
        return rows

    def _hand_over_exclusions(self) -> int:
        rows = self._take_exclusions()
        for child in self.child_streams:
            if isinstance(child, DerivedChildStream):
                child.hand_over(rows)
        self._exclusion_batches += 1
        return self._exclusion_batches

    @override
    def generate_child_contexts(
        self, record: Record, context: Context | None
    ) -> Iterable[Context | None]:
        # Global exclusions are read from the profiles themselves, handed over in batches.
        if len(self._exclusions) >= DERIVED_BATCH:
            yield {"batch": self._hand_over_exclusions()}

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        self._exclusions = []
        self._exclusion_batches = 0
        yield from super().get_records(context)
        if self._exclusions:
            self._sync_children({"batch": self._hand_over_exclusions()})

    @override
    @property
    def is_sorted(self) -> bool:
        return True


class MetricsStream(KlaviyoStream):
    """Define custom stream."""

    name = "metrics"
    path = "/metrics"
    primary_keys = ["id"]
    replication_key = None

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]
        integration = row.get("attributes", {}).get("integration")
        if isinstance(integration, dict):
            category = integration.get("category")
            if isinstance(category, dict):
                integration["category"] = category.get("category")
            elif category is not None and not isinstance(category, str):
                integration["category"] = str(category)
        return row


class ListsStream(KlaviyoStream):
    """Define custom stream.

    Read whole every run (no replication key): a list's ``updated`` doesn't change when profiles
    join or leave it, and its members (listperson, a child stream) are read for each list this
    stream returns, so an incremental read would leave the membership of unchanged lists stale.
    """

    name = "lists"
    path = "/lists"
    primary_keys = ["id"]
    replication_key = None

    @override
    def get_child_context(self, record: Record, context: Context | None) -> Context | None:
        context = dict(context) if context else {}
        context["list_id"] = record["id"]

        return super().get_child_context(record, context)

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]
        return row


class ListPersonStream(KlaviyoStream):
    """Define custom stream."""

    name = "listperson"
    path = "/lists/{list_id}/relationships/profiles/"
    primary_keys = ["list_id", "id"]
    replication_key = None
    parent_stream_type = ListsStream
    # Klaviyo's limit for this endpoint in current revisions (2026-07-15; 1000 in 2024-02-15).
    max_page_size = 100

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        row["list_id"] = context["list_id"] if context else None
        return row


class FlowsStream(KlaviyoStream):
    """Define custom stream."""

    name = "flows"
    path = "/flows"
    primary_keys = ["id"]
    replication_key = "updated"
    is_sorted = True

    @override
    def get_child_context(self, record: Record, context: Context | None) -> Context | None:
        return {"flow_id": record["id"]}

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]
        return row


class SegmentsStream(KlaviyoStream):
    """Define segments stream.

    Read whole every run (no replication key), like lists: a segment's ``updated`` doesn't change
    when profiles join or leave it, and its members (segment_profiles, a child stream) are read
    for each segment this stream returns.
    """

    name = "segments"
    path = "/segments"
    primary_keys = ["id"]
    replication_key = None

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row.get("attributes", {}).get("updated")
        return row

    @override
    def get_child_context(self, record: Record, context: Context | None) -> Context | None:
        return {"segment_id": record["id"]}


class TemplatesStream(KlaviyoStream):
    """Define custom stream."""

    name = "templates"
    path = "/templates"
    primary_keys = ["id"]
    replication_key = "updated"

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        row["updated"] = row["attributes"]["updated"]
        return row

    @property
    def is_sorted(self) -> bool:
        return True


# --- Fivetran parity: accounts, campaign lists and messages, flow actions and messages, forms
# and their versions, tags and tag groups, segment members, global exclusions -----------------


def global_exclusions(profile: Mapping[str, Any]) -> list[dict[str, Any]]:
    """A profile's global email suppressions (Klaviyo's global exclusions), one row each."""
    marketing = (
        ((profile.get("attributes") or {}).get("subscriptions") or {}).get("email") or {}
    ).get("marketing") or {}
    rows: list[dict[str, Any]] = []
    seen: set[tuple[Any, Any]] = set()
    # `suppression` in current revisions; `suppressions` in older ones.
    for item in (marketing.get("suppression") or []) + (marketing.get("suppressions") or []):
        if not isinstance(item, dict) or not item.get("reason"):
            continue
        key = (item.get("reason"), item.get("timestamp"))
        if key in seen:
            continue
        seen.add(key)
        rows.append(
            {
                "profile_id": profile["id"],
                "reason": item.get("reason"),
                "timestamp": item.get("timestamp"),
            }
        )
    return rows


class AccountsStream(KlaviyoStream):
    """The key's Klaviyo account (one row): contact information, timezone, currency."""

    name = "accounts"
    path = "/accounts"
    primary_keys = ["id"]
    replication_key = None


class CampaignListsStream(DerivedChildStream):
    """Each list or segment a campaign is sent to (included) or held back from (excluded).

    Read from the campaign's own ``audiences`` (no request of its own).
    """

    name = "campaign_lists"
    primary_keys = ["campaign_id", "list_id"]
    replication_key = None
    parent_stream_type = CampaignsStream

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        context = context or {}
        audiences = context.get("audiences") or {}
        for kind in ("included", "excluded"):
            for list_id in audiences.get(kind) or []:
                yield {
                    "campaign_id": context.get("campaign_id"),
                    "list_id": str(list_id),
                    "list_included_or_excluded": kind,
                }


def _message_content_value(definition: Mapping[str, Any], key: str) -> Any:  # noqa: ANN401
    content = definition.get("content")
    return content.get(key) if isinstance(content, dict) else None


def _message_content(definition: Mapping[str, Any]) -> dict[str, Any]:
    content = definition.get("content")
    content = content if isinstance(content, dict) else {}
    return {
        "content_subject": content.get("subject"),
        "content_preview_text": content.get("preview_text"),
        "content_from_email": content.get("from_email"),
        "content_from_label": content.get("from_label"),
        "content_reply_to_email": content.get("reply_to_email"),
        "content_cc_email": content.get("cc_email"),
        "content_bcc_email": content.get("bcc_email"),
        "content_title": content.get("title"),
        "content_body": content.get("body"),
    }


class CampaignMessagesStream(UnpartitionedChildStream):
    """A campaign's messages (one per channel): subject, sender, template.

    Read for every campaign the campaigns stream returns (its bookmark: the campaigns changed;
    every campaign while this stream has never been read for all of them).
    """

    name = "campaign_messages"
    path = "/campaigns/{campaign_id}/campaign-messages"
    primary_keys = ["id"]
    replication_key = None
    parent_stream_type = CampaignsStream

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any]:
        params = super().get_url_params(context, next_page_token)
        if not next_page_token:
            # The template's id: included (its name only, not its HTML) so it is always there.
            params["include"] = "template"
            params["fields[template]"] = "name"
        return params

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        attributes = row.pop("attributes", None) or {}
        definition = attributes.get("definition")
        definition = definition if isinstance(definition, dict) else {}
        out: dict[str, Any] = {
            "id": row["id"],
            "type": row.get("type"),
            "campaign_id": relationship_id(row, "campaign") or (context or {}).get("campaign_id"),
            "template_id": relationship_id(row, "template"),
            "image_id": relationship_id(row, "image"),
            "channel": definition.get("channel"),
            "label": definition.get("label"),
            **_message_content(definition),
            "media_url": _message_content_value(definition, "media_url"),
            "definition": json_text(definition or None),
            "send_times": json_text(attributes.get("send_times")),
            "created_at": attributes.get("created_at"),
            "updated_at": attributes.get("updated_at"),
        }
        return out


# Flow actions that send a message (their flow messages are read); the rest (delays, splits)
# have none.
MESSAGE_ACTION_PREFIX = "send-"


class FlowActionsStream(UnpartitionedChildStream):
    """A flow's actions: sends, delays and splits, each with its definition.

    Read for every flow the flows stream returns (its bookmark: the flows changed; every flow
    while this stream or flow_messages has never been read for all of them).
    """

    name = "flow_actions"
    path = "/flows/{flow_id}/flow-actions"
    primary_keys = ["id"]
    replication_key = None
    parent_stream_type = FlowsStream
    max_page_size = 50

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        attributes = row.get("attributes") or {}
        definition = attributes.get("definition")
        definition = definition if isinstance(definition, dict) else {}
        data = definition.get("data")
        data = data if isinstance(data, dict) else {}
        return {
            "id": row["id"],
            "type": row.get("type"),
            "flow_id": relationship_id(row, "flow") or (context or {}).get("flow_id"),
            "action_type": definition.get("type") or attributes.get("action_type"),
            "status": data.get("status") or attributes.get("status"),
            "flow_message_ids": relationship_ids(row, "flow-messages"),
            "definition": json_text(definition or None),
            "created": attributes.get("created"),
            "updated": attributes.get("updated"),
        }

    @override
    def generate_child_contexts(
        self, record: Record, context: Context | None
    ) -> Iterable[Context | None]:
        # Only actions that send a message have flow messages: no request for a delay or split.
        if record.get("flow_message_ids") or str(record.get("action_type") or "").startswith(
            MESSAGE_ACTION_PREFIX
        ):
            yield {"flow_id": record.get("flow_id"), "flow_action_id": record["id"]}


class FlowMessagesStream(UnpartitionedChildStream):
    """The message a flow's send action sends: channel, subject, sender, template."""

    name = "flow_messages"
    path = "/flow-actions/{flow_action_id}/flow-messages"
    primary_keys = ["id"]
    replication_key = None
    parent_stream_type = FlowActionsStream
    max_page_size = 50

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        attributes = row.get("attributes") or {}
        definition = attributes.get("definition")
        definition = definition if isinstance(definition, dict) else {}
        context = context or {}
        return {
            "id": row["id"],
            "type": row.get("type"),
            "flow_id": context.get("flow_id"),
            "flow_action_id": relationship_id(row, "flow-action") or context.get("flow_action_id"),
            "template_id": relationship_id(row, "template") or _text(definition.get("template_id")),
            "name": definition.get("name") or attributes.get("name"),
            "channel": attributes.get("channel"),
            "content_subject": definition.get("subject_line"),
            "content_preview_text": definition.get("preview_text"),
            "content_from_email": definition.get("from_email"),
            "content_from_label": definition.get("from_label"),
            "content_reply_to_email": definition.get("reply_to_email"),
            "content_cc_email": definition.get("cc_email"),
            "content_bcc_email": definition.get("bcc_email"),
            "content_title": definition.get("title"),
            "content_body": definition.get("body")
            if isinstance(definition.get("body"), str)
            else None,
            "definition": json_text(definition or None),
            "created": attributes.get("created"),
            "updated": attributes.get("updated"),
        }


class FormsStream(KlaviyoStream):
    """Sign-up forms, read from their bookmark (updated_at)."""

    name = "forms"
    path = "/forms"
    primary_keys = ["id"]
    replication_key = "updated_at"
    is_sorted = True
    max_page_size = 100

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        attributes = row.get("attributes") or {}
        return {
            "id": row["id"],
            "type": row.get("type"),
            "name": attributes.get("name"),
            "status": attributes.get("status"),
            "ab_test": attributes.get("ab_test"),
            "created_at": attributes.get("created_at"),
            "updated_at": attributes.get("updated_at"),
        }

    @override
    def get_child_context(self, record: Record, context: Context | None) -> Context | None:
        return {"form_id": record["id"]}


class FormVersionsStream(UnpartitionedChildStream):
    """A form's versions (A/B variations, draft and live), read for every form changed."""

    name = "form_versions"
    path = "/forms/{form_id}/form-versions"
    primary_keys = ["id"]
    replication_key = None
    parent_stream_type = FormsStream
    max_page_size = 100

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        attributes = row.get("attributes") or {}
        ab_test = attributes.get("ab_test")
        ab_test = ab_test if isinstance(ab_test, dict) else {}
        return {
            "id": row["id"],
            "type": row.get("type"),
            "form_id": relationship_id(row, "form") or (context or {}).get("form_id"),
            "form_type": attributes.get("form_type"),
            "variation_name": attributes.get("variation_name"),
            "ab_test_variation_name": ab_test.get("variation_name"),
            "status": attributes.get("status"),
            "created_at": attributes.get("created_at"),
            "updated_at": attributes.get("updated_at"),
        }


class TagGroupsStream(KlaviyoStream):
    """Tag groups (read whole: Klaviyo has no change filter for them)."""

    name = "tag_groups"
    path = "/tag-groups"
    primary_keys = ["id"]
    replication_key = None
    max_page_size = 25

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        attributes = row.get("attributes") or {}
        return {
            "id": row["id"],
            "type": row.get("type"),
            "name": attributes.get("name"),
            "exclusive": attributes.get("exclusive"),
            "default": attributes.get("default"),
        }


class TagsStream(KlaviyoStream):
    """Tags and their group (read whole: Klaviyo has no change filter for them)."""

    name = "tags"
    path = "/tags"
    primary_keys = ["id"]
    replication_key = None
    max_page_size = 50

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any]:
        params = super().get_url_params(context, next_page_token)
        if not next_page_token:
            params["include"] = "tag-group"  # so the group's id is always there
        return params

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        attributes = row.get("attributes") or {}
        return {
            "id": row["id"],
            "type": row.get("type"),
            "name": attributes.get("name"),
            "tag_group_id": relationship_id(row, "tag-group"),
        }


class SegmentProfilesStream(KlaviyoStream):
    """A segment's members: every segment, every run.

    Membership changes don't move a segment's ``updated``.
    """

    name = "segment_profiles"
    path = "/segments/{segment_id}/relationships/profiles"
    primary_keys = ["segment_id", "profile_id"]
    replication_key = None
    parent_stream_type = SegmentsStream
    max_page_size = 100

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record | None:
        return {"segment_id": (context or {}).get("segment_id"), "profile_id": row.get("id")}


class GlobalExclusionsStream(DerivedChildStream):
    """Profiles Klaviyo won't email (hard bounce, spam complaint, unsubscribe, ...).

    One row per suppression, read from the profiles stream's records (no request of its own):
    the profiles changed since its bookmark, or every profile while this stream has never been
    read for all of them.
    """

    name = "global_exclusions"
    primary_keys = ["profile_id", "reason"]
    replication_key = None
    parent_stream_type = ProfilesStream


class SegmentSeriesReportStream(KlaviyoStream):
    """Define custom stream that uses a POST request.

    The Klaviyo endpoint for segment series reports requires a POST call with a
    JSON body; the default RESTStream implementation issues GET requests, so we
    override the method and enable JSON payloads here.
    """

    name = "segment_series_report"
    path = "/segment-series-reports"
    primary_keys = ["report_name", "segment_id", "date", "statistic_name"]
    records_jsonpath = "$"  # Pass entire response

    # force POST instead of the default GET
    http_method = "POST"
    # tell the base class to send the prepared payload as JSON
    payload_as_json = True
    schema = StreamSchema(SCHEMAS_DIR, key="segment_series_report")

    def __init__(
        self,
        tap: Tap,
        *,
        report_config: dict[str, Any],
        report_name: str,
    ) -> None:
        """Initialize the stream with report config and name."""
        self._report_config = report_config
        super().__init__(tap=tap, name=report_name)

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Get records by flattening segment series report data.

        Override to handle custom extraction logic for this stream.
        """
        # Call the parent to get responses, then flatten them
        for record in super().get_records(context):
            # record here is the full response object due to records_jsonpath
            # We need to flatten it into individual records
            yield from self._flatten_response_record(record)

    def _flatten_response_record(
        self,
        response_record: dict[str, Any],
    ) -> Iterable[dict[str, Any]]:
        """Flatten a segment series report response record."""
        # Check if this is the full response structure
        if "data" in response_record and isinstance(response_record.get("data"), dict):
            attributes = response_record.get("data", {}).get("attributes", {})
            results = attributes.get("results", [])
            date_times = attributes.get("date_times", [])

            for result in results:
                segment_id = result.get("groupings", {}).get("segment_id")
                statistics = result.get("statistics", {})

                for stat_name, stat_values in statistics.items():
                    for date_idx, date in enumerate(date_times):
                        yield {
                            "report_name": self.name,
                            "date": date,
                            "segment_id": segment_id,
                            "statistic_name": stat_name,
                            "statistic_value": stat_values[date_idx],
                        }
        else:
            # Pass through if not the expected structure
            yield response_record

    @override
    def prepare_request_payload(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any] | None:
        # The Klaviyo segment series report endpoint *requires* a JSON body
        # describing details such as the statistics to compute, the
        # interval, and the timeframe.
        #
        config = self._report_config
        return {
            "data": {
                "type": "segment-series-report",
                "attributes": {
                    "statistics": config.get(
                        "statistics",
                        [
                            "members_added",
                            "total_members",
                            "members_removed",
                            "net_members_changed",
                        ],
                    ),
                    "interval": config.get("interval", "daily"),
                    "timeframe": config.get("timeframe", {"key": "last_7_days"}),
                },
            }
        }

    @classmethod
    def from_config(cls, tap: Tap) -> list[SegmentSeriesReportStream]:
        """Build zero or more segment series report streams from tap config."""
        named_reports = _get_report_config_list_value(tap.config, "segment_series_reports")
        streams: list[SegmentSeriesReportStream] = []

        for report in named_reports:
            report_name = report["name"]
            streams.append(cls(tap, report_config=report, report_name=report_name))

        return streams


class CampaignValuesReportStream(KlaviyoStream):
    """The Klaviyo endpoint for campaign values reports requires a POST call with a JSON body.

    The default RESTStream implementation issues GET requests, so we
    override the method and enable JSON payloads here.
    """

    name = "campaign_values_report"
    path = "/campaign-values-reports"
    primary_keys = [
        "report_name",
        "campaign_id",
        "campaign_message_id",
        "send_channel",
        "statistic_name",
    ]
    records_jsonpath = "$"  # Pass entire response
    # force POST instead of the default GET
    http_method = "POST"
    # tell the base class to send the prepared payload as JSON
    payload_as_json = True
    schema = StreamSchema(SCHEMAS_DIR, key="campaign_values_report")

    def __init__(
        self,
        tap: Tap,
        *,
        report_config: dict[str, Any],
        report_name: str,
    ) -> None:
        """Initialize the stream with report config and name."""
        self._report_config = report_config
        super().__init__(tap=tap, name=report_name)

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Get records by flattening campaign values report data.

        Override to handle custom extraction logic for this stream.
        """
        # Call the parent to get responses, then flatten them
        for record in super().get_records(context):
            # record here is the full response object due to records_jsonpath
            # We need to flatten it into individual records
            yield from self._flatten_response_record(record)

    def _flatten_response_record(
        self,
        response_record: dict[str, Any],
    ) -> Iterable[dict[str, Any]]:
        """Flatten a campaign values report response record."""
        if "data" in response_record and isinstance(response_record.get("data"), dict):
            attributes = response_record.get("data", {}).get("attributes", {})
            results = attributes.get("results", [])
            date_times = attributes.get("date_times", [])

            for result in results:
                groupings = result.get("groupings", {}) or {}
                campaign_id = groupings.get("campaign_id")
                campaign_message_id = groupings.get("campaign_message_id")
                send_channel = groupings.get("send_channel")
                statistics = result.get("statistics", {})
                for stat_name, stat_value in statistics.items():
                    if date_times:
                        for date_idx, date in enumerate(date_times):
                            yield {
                                "report_name": self.name,
                                "date": date,
                                "campaign_id": campaign_id,
                                "campaign_message_id": campaign_message_id,
                                "send_channel": send_channel,
                                "statistic_name": stat_name,
                                "statistic_value": (
                                    stat_value[date_idx]
                                    if isinstance(stat_value, list) and date_idx < len(stat_value)
                                    else None
                                    if isinstance(stat_value, list)
                                    else stat_value
                                ),
                            }
                    else:
                        yield {
                            "report_name": self.name,
                            "campaign_id": campaign_id,
                            "campaign_message_id": campaign_message_id,
                            "send_channel": send_channel,
                            "statistic_name": stat_name,
                            "statistic_value": stat_value,
                        }
        else:
            # Pass through if not the expected structure
            yield response_record

    @override
    def prepare_request_payload(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any] | None:
        # The Klaviyo campaign values report endpoint requires a JSON body
        # describing details such as the statistics to compute, the
        # timeframe, and optionally a conversion metric id.
        #
        config = self._report_config
        attributes = {
            "statistics": config.get(
                "statistics",
                [
                    "opens_unique",
                    "open_rate",
                    "delivered",
                    "clicks_unique",
                    "click_to_open_rate",
                    "revenue_per_recipient",
                ],
            ),
            "timeframe": config.get("timeframe", {"key": "last_7_days"}),
        }
        if config.get("conversion_metric_id"):
            attributes["conversion_metric_id"] = config["conversion_metric_id"]

        return {
            "data": {
                "type": "campaign-values-report",
                "attributes": attributes,
            }
        }

    @classmethod
    def from_config(cls, tap: Tap) -> list[CampaignValuesReportStream]:
        """Build zero or more campaign values report streams from tap config."""
        named_reports = _get_report_config_list_value(tap.config, "campaign_values_reports")
        streams: list[CampaignValuesReportStream] = []

        for report in named_reports:
            report_name = report["name"]
            streams.append(cls(tap, report_config=report, report_name=report_name))

        return streams

    @property
    def is_sorted(self) -> bool:
        return True


class FlowValuesReportStream(KlaviyoStream):
    """The Klaviyo endpoint for flow values reports requires a POST call with a JSON body.

    The default RESTStream implementation issues GET requests, so we
    override the method and enable JSON payloads here.
    """

    name = "flow_values_report"
    path = "/flow-values-reports"
    primary_keys = [
        "report_name",
        "flow_id",
        "flow_message_id",
        "send_channel",
        "statistic_name",
    ]
    records_jsonpath = "$"  # Pass entire response
    # force POST instead of the default GET
    http_method = "POST"
    # tell the base class to send the prepared payload as JSON
    payload_as_json = True
    schema = StreamSchema(SCHEMAS_DIR, key="flow_values_report")

    def __init__(
        self,
        tap: Tap,
        *,
        report_config: dict[str, Any],
        report_name: str,
    ) -> None:
        """Initialize the stream with report config and name."""
        self._report_config = report_config
        super().__init__(tap=tap, name=report_name)

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Get records by flattening flow values report data.

        Override to handle custom extraction logic for this stream.
        """
        # Call the parent to get responses, then flatten them
        for record in super().get_records(context):
            # record here is the full response object due to records_jsonpath
            # We need to flatten it into individual records
            yield from self._flatten_response_record(record)

    def _flatten_response_record(
        self,
        response_record: dict[str, Any],
    ) -> Iterable[dict[str, Any]]:
        """Flatten a flow values report response record."""
        if "data" in response_record and isinstance(response_record.get("data"), dict):
            attributes = response_record.get("data", {}).get("attributes", {})
            results = attributes.get("results", [])
            date_times = attributes.get("date_times", [])

            for result in results:
                groupings = result.get("groupings", {}) or {}
                flow_id = groupings.get("flow_id")
                flow_message_id = groupings.get("flow_message_id")
                send_channel = groupings.get("send_channel")
                statistics = result.get("statistics", {})
                for stat_name, stat_value in statistics.items():
                    if date_times:
                        for date_idx, date in enumerate(date_times):
                            yield {
                                "report_name": self.name,
                                "date": date,
                                "flow_id": flow_id,
                                "flow_message_id": flow_message_id,
                                "send_channel": send_channel,
                                "statistic_name": stat_name,
                                "statistic_value": (
                                    stat_value[date_idx]
                                    if isinstance(stat_value, list) and date_idx < len(stat_value)
                                    else None
                                    if isinstance(stat_value, list)
                                    else stat_value
                                ),
                            }
                    else:
                        yield {
                            "report_name": self.name,
                            "flow_id": flow_id,
                            "flow_message_id": flow_message_id,
                            "send_channel": send_channel,
                            "statistic_name": stat_name,
                            "statistic_value": stat_value,
                        }
        else:
            # Pass through if not the expected structure
            yield response_record

    @override
    def prepare_request_payload(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any] | None:
        # The Klaviyo flow values report endpoint requires a JSON body
        # describing details such as the statistics to compute, timeframe,
        # and optionally a conversion metric id.
        #
        config = self._report_config
        attributes = {
            "statistics": config.get(
                "statistics",
                [
                    "opens",
                    "open_rate",
                    "delivered",
                    "clicks",
                    "click_rate",
                    "click_to_open_rate",
                    "unsubscribe_rate",
                    "conversion_rate",
                    "revenue_per_recipient",
                ],
            ),
            "timeframe": config.get("timeframe", {"key": "last_7_days"}),
        }
        if config.get("conversion_metric_id"):
            attributes["conversion_metric_id"] = config["conversion_metric_id"]

        return {
            "data": {
                "type": "flow-values-report",
                "attributes": attributes,
            }
        }

    @classmethod
    def from_config(cls, tap: Tap) -> list[FlowValuesReportStream]:
        """Build zero or more flow values report streams from tap config."""
        named_reports = _get_report_config_list_value(tap.config, "flow_values_reports")
        streams: list[FlowValuesReportStream] = []

        for report in named_reports:
            report_name = report["name"]
            streams.append(cls(tap, report_config=report, report_name=report_name))

        return streams

    @property
    def is_sorted(self) -> bool:
        return True


class FlowSeriesReportStream(KlaviyoStream):
    """The Klaviyo endpoint for flow series reports requires a POST call with a JSON body."""

    name = "flow_series_report"
    path = "/flow-series-reports"
    primary_keys = [
        "report_name",
        "flow_id",
        "flow_message_id",
        "send_channel",
        "date",
        "statistic_name",
    ]
    records_jsonpath = "$"
    http_method = "POST"
    payload_as_json = True
    schema = StreamSchema(SCHEMAS_DIR, key="flow_series_report")

    def __init__(
        self,
        tap: Tap,
        *,
        report_config: dict[str, Any],
        report_name: str,
    ) -> None:
        """Initialize the stream with report config and name."""
        self._report_config = report_config
        super().__init__(tap=tap, name=report_name)

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Get records by flattening flow series report data."""
        for record in super().get_records(context):
            yield from self._flatten_response_record(record)

    def _flatten_response_record(
        self,
        response_record: dict[str, Any],
    ) -> Iterable[dict[str, Any]]:
        """Flatten a flow series report response record."""
        if "data" in response_record and isinstance(response_record.get("data"), dict):
            attributes = response_record.get("data", {}).get("attributes", {})
            results = attributes.get("results", [])
            date_times = attributes.get("date_times", [])

            for result in results:
                groupings = result.get("groupings", {}) or {}
                flow_id = groupings.get("flow_id")
                flow_message_id = groupings.get("flow_message_id")
                send_channel = groupings.get("send_channel")
                statistics = result.get("statistics", {})

                for stat_name, stat_values in statistics.items():
                    for date_idx, date in enumerate(date_times):
                        yield {
                            "report_name": self.name,
                            "date": date,
                            "flow_id": flow_id,
                            "flow_message_id": flow_message_id,
                            "send_channel": send_channel,
                            "statistic_name": stat_name,
                            "statistic_value": (
                                stat_values[date_idx]
                                if isinstance(stat_values, list) and date_idx < len(stat_values)
                                else None
                                if isinstance(stat_values, list)
                                else stat_values
                            ),
                        }
        else:
            yield response_record

    @override
    def prepare_request_payload(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any] | None:
        """Prepare the JSON body for the flow series report."""
        config = self._report_config
        attributes = {
            "statistics": config.get(
                "statistics",
                [
                    "opens",
                    "open_rate",
                    "delivered",
                    "clicks",
                    "click_rate",
                    "click_to_open_rate",
                    "unsubscribe_rate",
                    "conversion_rate",
                    "revenue_per_recipient",
                ],
            ),
            "interval": config.get("interval", "daily"),
            "timeframe": config.get("timeframe", {"key": "last_7_days"}),
        }
        if config.get("conversion_metric_id"):
            attributes["conversion_metric_id"] = config["conversion_metric_id"]

        return {
            "data": {
                "type": "flow-series-report",
                "attributes": attributes,
            },
        }

    @classmethod
    def from_config(cls, tap: Tap) -> list[FlowSeriesReportStream]:
        """Build zero or more flow series report streams from tap config."""
        named_reports = _get_report_config_list_value(tap.config, "flow_series_reports")
        streams: list[FlowSeriesReportStream] = []

        for report in named_reports:
            report_name = report["name"]
            streams.append(cls(tap, report_config=report, report_name=report_name))

        return streams


class QueryMetricAggregatesStream(KlaviyoStream):
    """Define custom stream for Klaviyo query metric aggregates."""

    name = "query_metric_aggregates"
    path = "/metric-aggregates"
    primary_keys = ["report_name", "metric_id", "date", "dimensions", "measurement_name"]
    replication_key = "date"
    records_jsonpath = "$"
    http_method = "POST"
    payload_as_json = True
    schema = StreamSchema(SCHEMAS_DIR, key="query_metric_aggregates")

    def __init__(
        self,
        tap: Tap,
        *,
        report_config: dict[str, Any],
        report_name: str,
    ) -> None:
        """Initialize the stream with report config and name."""
        self._report_config = report_config
        super().__init__(tap=tap, name=report_name)

    @override
    def get_records(self, context: Context | None) -> Iterable[dict[str, Any]]:
        """Get records by flattening metric aggregate response data."""
        for record in super().get_records(context):
            yield from self._flatten_response_record(record)

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any]:
        """Return query params without the default replication filter.

        This endpoint expects datetime filtering in the POST body. The base
        stream implementation would append a query-string filter using the
        replication key (`date`), but Klaviyo does not allow filtering this
        resource on `date`.
        """
        params: dict[str, Any] = {}
        if next_page_token:
            params.update(parse_qsl(next_page_token.query))
        return params

    def _flatten_response_record(
        self,
        response_record: dict[str, Any],
    ) -> Iterable[dict[str, Any]]:
        """Flatten a metric aggregate response into Singer records."""
        if "data" not in response_record or not isinstance(response_record.get("data"), dict):
            yield response_record
            return

        data = response_record["data"]
        attributes = data.get("attributes", {}) or {}
        dates = attributes.get("dates", []) or []
        rows = attributes.get("data", []) or []

        metric_id = self._metric_aggregate_config().get("metric_id")
        aggregate_id = data.get("id")

        for row in rows:
            dimensions = row.get("dimensions", []) or []
            measurements = row.get("measurements", {}) or {}

            for measurement_name, measurement_value in measurements.items():
                if dates and isinstance(measurement_value, list):
                    for date_idx, date in enumerate(dates):
                        yield {
                            "report_name": self.name,
                            "metric_aggregate_id": aggregate_id,
                            "metric_id": metric_id,
                            "date": date,
                            "dimensions": dimensions,
                            "measurement_name": measurement_name,
                            "measurement_value": (
                                measurement_value[date_idx]
                                if date_idx < len(measurement_value)
                                else None
                            ),
                        }
                else:
                    yield {
                        "report_name": self.name,
                        "metric_aggregate_id": aggregate_id,
                        "metric_id": metric_id,
                        "date": dates[0] if len(dates) == 1 else None,
                        "dimensions": dimensions,
                        "measurement_name": measurement_name,
                        "measurement_value": measurement_value,
                    }

    def _metric_aggregate_config(self) -> dict[str, Any]:
        """Return validated config for the query metric aggregates stream."""
        config = self._report_config

        if not config.get("metric_id"):
            msg = (
                "'query_metric_aggregates_reports[].metric_id' is required for the "
                "query_metric_aggregates stream."
            )
            raise ValueError(msg)

        return config

    @classmethod
    def from_config(cls, tap: Tap) -> list[QueryMetricAggregatesStream]:
        """Build zero or more metric aggregate streams from tap config."""
        named_reports = _get_report_config_list_value(tap.config, "query_metric_aggregates_reports")
        streams: list[QueryMetricAggregatesStream] = []

        for report in named_reports:
            report_name = report["name"]
            streams.append(cls(tap, report_config=report, report_name=report_name))

        return streams

    def _get_filter_start(self, context: Context | None) -> str:
        """Return the lower datetime bound from state, config, or default."""
        if start_timestamp := self.get_starting_timestamp(context):
            return start_timestamp.isoformat()

        if start_date := self.config.get("start_date"):
            return cast("str", start_date)

        return DEFAULT_START_DATE

    def _get_filter_end(self, timezone_name: str | None) -> str:
        """Return the exclusive upper datetime bound at the end of today."""
        tzinfo: timezone | ZoneInfo = timezone.utc
        if timezone_name:
            tzinfo = ZoneInfo(timezone_name)

        now = datetime.now(tzinfo)
        tomorrow = now.date() + timedelta(days=1)
        return datetime.combine(tomorrow, time.min, tzinfo=tzinfo).isoformat()

    def _build_filters(self, context: Context | None, config: dict[str, Any]) -> list[str]:
        """Merge configured filters with state-driven datetime bounds."""
        configured_filters = config.get("filter", [])
        if not isinstance(configured_filters, list):
            msg = "'query_metric_aggregates_reports[].filter' must be an array when provided."
            raise TypeError(msg)

        datetime_prefixes = (
            "greater-than(datetime,",
            "greater-or-equal(datetime,",
            "less-than(datetime,",
            "less-or-equal(datetime,",
        )
        filters = [
            filter_value
            for filter_value in configured_filters
            if not (isinstance(filter_value, str) and filter_value.startswith(datetime_prefixes))
        ]
        filters.extend(
            [
                f"greater-or-equal(datetime,{self._get_filter_start(context)})",
                f"less-than(datetime,{self._get_filter_end(config.get('timezone'))})",
            ],
        )
        return filters

    @override
    def prepare_request_payload(
        self,
        context: Context | None,
        next_page_token: ParseResult | None,
    ) -> dict[str, Any] | None:
        """Prepare the JSON body for the metric aggregates query."""
        config = self._metric_aggregate_config()
        attributes = {
            "metric_id": config["metric_id"],
            "measurements": config.get("measurements", ["count"]),
            "interval": config.get("interval", "day"),
            "page_size": config.get("page_size", 500),
            "filter": self._build_filters(context, config),
        }

        optional_keys = ("page_cursor", "by", "return_fields", "timezone", "sort")
        for key in optional_keys:
            if key in config and config[key] is not None:
                attributes[key] = config[key]

        return {
            "data": {
                "type": "metric-aggregate",
                "attributes": attributes,
            },
        }
