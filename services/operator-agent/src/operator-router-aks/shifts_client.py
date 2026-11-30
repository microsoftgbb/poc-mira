# Copyright (c) Microsoft. All rights reserved.
#
# Microsoft Teams Shifts lookup for operator-router.
#
# Why this exists (not just another Work IQ question): Work IQ's "ask" tool
# semantically searches documents/email/chat -- it has no connector for
# Teams Shifts schedule data, which lives in a separate structured Graph API
# (/teams/{id}/schedule/shifts), not as an indexable file. Live-tested
# 2026-09-02: asking ask_workiq "who is on shift today" came back asking the
# caller to point it at a SharePoint/Teams/file location, because there
# isn't one -- the schedule only exists inside the Shifts app. This module
# calls the Shifts API directly instead.
#
# Reuses the SAME MSAL token cache/refresh token as workiq_client.py (the
# one-time admin device-code sign-in from docs/WORKIQ_SETUP.md) -- no new
# interactive sign-in was needed. Confirmed live 2026-09-02: the existing
# cached refresh token silently acquired new Microsoft Graph scopes
# (Schedule.Read.All, User.ReadBasic.All) as soon as those scopes were added
# to the operator-router-workiq-client app registration and tenant-wide
# admin consent was granted for them -- MSAL refresh tokens aren't
# scope-restricted to what was requested at sign-in time, only to what the
# app has been granted consent for since.
#
# Same trust-model caveat as workiq_client.py: this only ever sees what the
# ONE FIXED admin identity is permitted to see (which, for Schedule.Read.All,
# is any team it's a member of or has access to) -- never anything tied to
# the actual voice caller's own identity.

import logging
import os
from datetime import datetime, timedelta
from typing import Optional
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from msal import PublicClientApplication, SerializableTokenCache

logger = logging.getLogger("operator_router.shifts")

GRAPH_SCOPES = ["https://graph.microsoft.com/Schedule.Read.All", "https://graph.microsoft.com/User.ReadBasic.All"]

# Team authority must be configured explicitly; never borrow a sample tenant.
DEFAULT_TEAM_ID = os.getenv("SHIFTS_TEAM_ID", "")
DEFAULT_TEAM_NAME = os.getenv("SHIFTS_TEAM_NAME", "Manufacturing and Supply")
SCHEDULING_GROUP_ID = os.getenv("SHIFTS_GROUP_ID", "")
SCHEDULING_GROUP_NAME = os.getenv("SHIFTS_GROUP_NAME", "")

# Configure from the team's Graph /schedule timeZone, not the radio caller's
# timezone. Shift timestamps are UTC; calendar-day boundaries are local.
SCHEDULE_TIMEZONE = ZoneInfo(os.getenv("SHIFTS_TEAM_TIMEZONE", "America/Denver"))


class ShiftsUnavailable(RuntimeError):
    """Raised when Shifts data can't be reached with a silently-refreshed
    token -- e.g. the refresh token was revoked, or the fixed identity lost
    access to the team, rather than silently failing or prompting for
    interactive auth from inside an unattended pod."""


def _load_cache(cache_path: str) -> SerializableTokenCache:
    cache = SerializableTokenCache()
    if os.path.exists(cache_path):
        cache.deserialize(open(cache_path).read())
    else:
        raise ShiftsUnavailable(
            f"No Work IQ/Graph token cache found at {cache_path}. Run the one-time "
            "device-code sign-in in docs/WORKIQ_SETUP.md and mount the resulting "
            "cache as the operator-router-workiq-cache Secret."
        )
    return cache


def _get_graph_token(app_id: str, tenant_id: str, cache_path: str) -> str:
    cache = _load_cache(cache_path)
    app = PublicClientApplication(
        client_id=app_id,
        authority=f"https://login.microsoftonline.com/{tenant_id}",
        token_cache=cache,
    )
    accounts = app.get_accounts()
    if not accounts:
        raise ShiftsUnavailable("Token cache has no cached account -- redo the one-time sign-in.")

    result = app.acquire_token_silent(GRAPH_SCOPES, account=accounts[0])
    if not result or "access_token" not in result:
        error = (result or {}).get("error_description", "silent refresh returned no token")
        raise ShiftsUnavailable(f"Graph silent token refresh failed: {error}")

    return result["access_token"]


def _resolve_display_name(user_id: str, token: str, timeout_seconds: float) -> str:
    import httpx

    response = httpx.get(
        f"https://graph.microsoft.com/v1.0/users/{user_id}",
        params={"$select": "displayName"},
        headers={"Authorization": "Bearer " + token},
        timeout=timeout_seconds,
    )
    if response.status_code != 200:
        return user_id  # fall back to the raw id rather than fail the whole lookup
    return response.json().get("displayName", user_id)


def _shift_pages(team_id: str, token: str, timeout_seconds: float) -> list[dict]:
    import httpx

    url = f"https://graph.microsoft.com/v1.0/teams/{team_id}/schedule/shifts"
    seen = set()
    shifts = []
    with httpx.Client(headers={"Authorization": "Bearer " + token},
                      timeout=timeout_seconds) as client:
        while url:
            parsed = urlsplit(url)
            if (parsed.scheme != "https" or parsed.netloc != "graph.microsoft.com"
                    or parsed.path != f"/v1.0/teams/{team_id}/schedule/shifts"
                    or url in seen or len(seen) >= 100):
                raise ShiftsUnavailable("Invalid or excessive Shifts pagination; no complete result.")
            seen.add(url)
            response = client.get(url)
            if response.status_code != 200:
                raise ShiftsUnavailable(f"Shifts lookup failed (HTTP {response.status_code}).")
            data = response.json()
            if not isinstance(data, dict) or not isinstance(data.get("value"), list):
                raise ShiftsUnavailable("Shifts returned an invalid collection.")
            shifts.extend(data["value"])
            url = data.get("@odata.nextLink")
            if url is not None and not isinstance(url, str):
                raise ShiftsUnavailable("Shifts returned invalid pagination.")
    return shifts


def _interval(shared: dict) -> tuple[datetime, datetime]:
    try:
        start = datetime.fromisoformat(shared["startDateTime"].replace("Z", "+00:00"))
        end = datetime.fromisoformat(shared["endDateTime"].replace("Z", "+00:00"))
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise ShiftsUnavailable("Shifts returned an invalid time interval.") from exc
    if start.tzinfo is None or end.tzinfo is None or end <= start:
        raise ShiftsUnavailable("Shifts returned an invalid time interval.")
    return start.astimezone(SCHEDULE_TIMEZONE), end.astimezone(SCHEDULE_TIMEZONE)


def get_shift_schedule(
    date_str: Optional[str],
    app_id: str,
    tenant_id: str,
    cache_path: str,
    team_id: str = DEFAULT_TEAM_ID,
    team_name: str = DEFAULT_TEAM_NAME,
    timeout_seconds: float = 30.0,
    *,
    active_now: bool = False,
    group_id: str = SCHEDULING_GROUP_ID,
    group_name: str = SCHEDULING_GROUP_NAME,
) -> str:
    """Read published shifts active now or overlapping a local calendar date."""
    import httpx

    if not team_id:
        raise ShiftsUnavailable("SHIFTS_TEAM_ID must identify the authorized team.")
    now = datetime.now(SCHEDULE_TIMEZONE)
    date_value = (date_str or "today").strip().lower()
    if active_now and date_value != "today":
        raise ShiftsUnavailable("Choose active_now without a date, or a calendar-date lookup.")
    if date_value in ("today", "tomorrow", "yesterday"):
        target_date = now.date() + timedelta(
            days={"today": 0, "tomorrow": 1, "yesterday": -1}[date_value]
        )
    else:
        try:
            target_date = datetime.strptime(date_value, "%Y-%m-%d").date()
        except ValueError as exc:
            raise ShiftsUnavailable("Use YYYY-MM-DD, today, tomorrow, or yesterday.") from exc

    day_start_local = datetime(target_date.year, target_date.month, target_date.day, tzinfo=SCHEDULE_TIMEZONE)
    day_end_local = day_start_local + timedelta(days=1)

    token = _get_graph_token(app_id, tenant_id, cache_path)
    try:
        shifts = _shift_pages(team_id, token, timeout_seconds)
    except (httpx.RequestError, ValueError) as exc:
        raise ShiftsUnavailable("Could not retrieve the complete published schedule.") from exc
    matches = []
    draft_matches = 0
    for shift in shifts:
        if not isinstance(shift, dict):
            raise ShiftsUnavailable("Shifts returned an invalid entry.")
        if group_id and shift.get("schedulingGroupId") != group_id:
            continue
        # Draft edits never replace the published roster or imply coverage.
        shared = shift.get("sharedShift")
        candidate = shared or shift.get("draftShift")
        if candidate is None:
            continue
        start, end = _interval(candidate)
        overlaps = start <= now < end if active_now else start < day_end_local and end > day_start_local
        if overlaps:
            if not shared:
                draft_matches += 1
            else:
                user_id = shift.get("userId")
                if not isinstance(user_id, str) or not user_id:
                    raise ShiftsUnavailable("A published shift has no assigned user.")
                matches.append((start, end, user_id))

    scope = f"{team_name} / {group_name}" if group_name else team_name
    period = f"right now ({now:%Y-%m-%d %H:%M %Z})" if active_now else f"on {target_date.isoformat()} ({SCHEDULE_TIMEZONE})"
    if not matches:
        note = " Unpublished draft shifts exist; share the schedule with the team." if draft_matches else ""
        return f"No published coverage found for {scope} {period}.{note}"

    matches.sort(key=lambda m: (m[0], m[2]))
    lines = []
    for start, end, user_id in matches:
        try:
            name = _resolve_display_name(user_id, token, timeout_seconds)
        except (httpx.RequestError, ValueError) as exc:
            raise ShiftsUnavailable("Could not resolve a scheduled person's name.") from exc
        lines.append(f"{name}: {start:%Y-%m-%d %I:%M %p %Z} to {end:%Y-%m-%d %I:%M %p %Z}")

    logger.info("shifts.lookup_finished team=%s date=%s count=%d", team_name, target_date.isoformat(), len(matches))
    return f"Published coverage for {scope} {period}: " + "; ".join(lines)
