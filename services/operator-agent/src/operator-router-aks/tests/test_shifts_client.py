import sys
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import shifts_client as shifts


class FixedClock(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 9, 10, 21, 30, tzinfo=ZoneInfo("UTC")).astimezone(tz)


def entry(start, end, user="synthetic-user-a", group="on-call", draft=False):
    return {
        "userId": user,
        "schedulingGroupId": group,
        "draftShift" if draft else "sharedShift": {
            "startDateTime": start, "endDateTime": end,
        },
    }


CURRENT = entry("2026-09-10T14:00:00Z", "2026-09-11T14:00:00Z")
PREVIOUS = entry("2026-09-09T14:00:00Z", "2026-09-10T14:00:00Z", "synthetic-user-b")


class ScheduleTests(unittest.TestCase):
    def setUp(self):
        for target, value in (
            ("datetime", FixedClock),
            ("SCHEDULE_TIMEZONE", ZoneInfo("America/Denver")),
            ("_get_graph_token", Mock(return_value="test-token")),
            ("_resolve_display_name", Mock(side_effect=lambda user, *_: user)),
        ):
            replacement = patch.object(shifts, target, value)
            replacement.start()
            self.addCleanup(replacement.stop)

    def lookup(self, rows, date=None, active_now=True):
        with patch.object(shifts, "_shift_pages", return_value=rows):
            return shifts.get_shift_schedule(
                date, "app", "tenant", "unused",
                team_id="team", team_name="Synthetic Team", active_now=active_now,
                group_id="on-call", group_name="Utility On-Call",
            )

    def test_active_now_returns_current_not_previous_or_other_group(self):
        other = entry("2026-09-10T14:00:00Z", "2026-09-11T14:00:00Z", "other", "day")
        result = self.lookup([PREVIOUS, other, CURRENT])
        self.assertIn("synthetic-user-a", result)
        self.assertNotIn("synthetic-user-b", result)
        self.assertNotIn("other:", result)
        self.assertIn("2026-09-11 08:00 AM MDT", result)

    def test_day_includes_overnight_carry_in(self):
        result = self.lookup([PREVIOUS, CURRENT], "2026-09-10", False)
        self.assertIn("synthetic-user-b", result)
        self.assertIn("synthetic-user-a", result)

    def test_exact_handoff_end_excluded_start_included(self):
        ending = entry("2026-09-09T21:30:00Z", "2026-09-10T21:30:00Z", "ending")
        starting = entry("2026-09-10T21:30:00Z", "2026-09-11T21:30:00Z", "starting")
        result = self.lookup([ending, starting])
        self.assertNotIn("ending:", result)
        self.assertIn("starting:", result)

    def test_draft_not_reported_as_coverage(self):
        draft = entry("2026-09-10T14:00:00Z", "2026-09-11T14:00:00Z", draft=True)
        result = self.lookup([draft])
        self.assertIn("No published coverage", result)
        self.assertIn("Unpublished draft", result)
        self.assertNotIn("synthetic-user-a:", result)

    def test_shared_roster_wins_over_unpublished_edits(self):
        changed = dict(CURRENT, draftShift={
            "startDateTime": "2026-09-12T14:00:00Z",
            "endDateTime": "2026-09-13T14:00:00Z",
        })
        self.assertIn("synthetic-user-a:", self.lookup([changed]))

    def test_tomorrow_includes_current_overnight_shift(self):
        self.assertIn("synthetic-user-a:", self.lookup([CURRENT], "tomorrow", False))

    def test_invalid_date_and_conflicting_now_are_explicit_errors(self):
        for date, active in (("invalid", False), ("tomorrow", True)):
            with self.subTest(date=date), self.assertRaises(shifts.ShiftsUnavailable):
                self.lookup([], date, active)

    def test_missing_or_naive_intervals_fail_not_empty(self):
        for start in ("bad", "2026-09-10T14:00:00", None):
            with self.subTest(start=start), self.assertRaises(shifts.ShiftsUnavailable):
                self.lookup([entry(start, "2026-09-11T14:00:00Z")])

    def test_empty_is_scoped_to_published_source(self):
        result = self.lookup([])
        self.assertIn("Synthetic Team / Utility On-Call right now", result)
        self.assertIn("No published coverage", result)

    def test_dst_local_day_overlap(self):
        row = entry("2026-10-31T14:00:00Z", "2026-11-01T15:00:00Z")
        result = self.lookup([row], "2026-11-01", False)
        self.assertIn("synthetic-user-a:", result)
        self.assertIn("2026-11-01 08:00 AM MST", result)

    def test_transport_error_is_not_empty_schedule(self):
        with patch.object(shifts, "_shift_pages", side_effect=httpx.ConnectError("offline")):
            with self.assertRaises(shifts.ShiftsUnavailable):
                shifts.get_shift_schedule(None, "app", "tenant", "unused", team_id="team")

    def test_missing_team_fails_before_token_or_graph_requests(self):
        with self.assertRaisesRegex(shifts.ShiftsUnavailable, "SHIFTS_TEAM_ID"):
            shifts.get_shift_schedule(None, "app", "tenant", "unused", team_id="")
        shifts._get_graph_token.assert_not_called()


class PaginationTests(unittest.TestCase):
    def pages(self, responses):
        client = Mock()
        client.__enter__ = Mock(return_value=client)
        client.__exit__ = Mock(return_value=False)
        client.get.side_effect = responses
        return client

    def response(self, body, status=200):
        return httpx.Response(status, json=body)

    def test_reads_all_pages(self):
        client = self.pages([
            self.response({"value": [PREVIOUS], "@odata.nextLink":
                           "https://graph.microsoft.com/v1.0/teams/team/schedule/shifts?$skip=1"}),
            self.response({"value": [CURRENT]}),
        ])
        with patch("httpx.Client", return_value=client):
            self.assertEqual(shifts._shift_pages("team", "test-token", 1), [PREVIOUS, CURRENT])
        self.assertEqual(client.get.call_count, 2)

    def test_rejects_foreign_or_repeated_next_link(self):
        for link in (
            "https://example.com/steal",
            "https://graph.microsoft.com/v1.0/teams/other/schedule/shifts",
            "https://graph.microsoft.com/v1.0/teams/team/schedule/shifts",
        ):
            client = self.pages([self.response({"value": [], "@odata.nextLink": link})])
            with self.subTest(link=link), patch("httpx.Client", return_value=client):
                with self.assertRaises(shifts.ShiftsUnavailable):
                    shifts._shift_pages("team", "test-token", 1)
                self.assertEqual(client.get.call_count, 1)

    def test_http_or_malformed_pages_never_return_partial_success(self):
        for response in (self.response({}, 403), self.response({"value": None})):
            client = self.pages([response])
            with patch("httpx.Client", return_value=client):
                with self.assertRaises(shifts.ShiftsUnavailable):
                    shifts._shift_pages("team", "test-token", 1)


if __name__ == "__main__":
    unittest.main()
