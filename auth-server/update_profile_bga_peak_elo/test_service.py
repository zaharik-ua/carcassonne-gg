from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from update_profile_bga_peak_elo.client import EloMaxApiClient, EloMaxApiError, parse_elo_max_response
from update_profile_bga_peak_elo.periods import PERIODS_2026
from update_profile_bga_peak_elo.service import ProfileBgaPeakEloService, normalize_player_ids


class FakeClient:
    def __init__(self, values):
        self.values = values
        self.calls = []

    def fetch_max_elo(self, bga_player_id, start_date, end_date):
        self.calls.append((bga_player_id, start_date, end_date))
        value = self.values.get((bga_player_id, start_date))
        if isinstance(value, Exception):
            raise value
        return value


class FakeResponse:
    def __init__(self, status_code, text):
        self.status_code = status_code
        self.text = text


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self.responses.pop(0)


JAN, MAY, SEP = (period.start_date for period in PERIODS_2026)


class ProfileBgaPeakEloServiceTest(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.temp_dir.name) / "auth.sqlite")
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE profiles (
                  id TEXT PRIMARY KEY,
                  bga_nickname TEXT,
                  gg_rating_position INTEGER,
                  deleted_at TEXT,
                  updated_at TEXT
                )
                """
            )
            conn.executemany(
                "INSERT INTO profiles (id, bga_nickname, gg_rating_position, deleted_at) VALUES (?, ?, ?, ?)",
                [
                    ("101", "First", 1, None),
                    ("102", "Second", 2, None),
                    ("103", "Third", 3, None),
                    ("104", "Deleted", 4, "2026-01-01"),
                ],
            )
            conn.commit()

    def tearDown(self):
        self.temp_dir.cleanup()

    def peak(self, player_id):
        with sqlite3.connect(self.db_path) as conn:
            return conn.execute(
                "SELECT bga_peak_elo_2026, bga_peak_elo_2026_updated_at FROM profiles WHERE id = ?",
                (player_id,),
            ).fetchone()

    def test_uses_three_periods_and_stores_the_maximum(self):
        client = FakeClient({(101, JAN): 410.4, (101, MAY): 455.6, (101, SEP): 430.0})
        service = ProfileBgaPeakEloService(db_path=self.db_path, client=client)

        result = service.update_player("101")

        self.assertEqual([call[1:] for call in client.calls], [(p.start_date, p.end_date) for p in PERIODS_2026])
        self.assertEqual(result["status"], "updated")
        self.assertEqual(result["value"], 456)
        self.assertEqual([p["value"] for p in result["periods"]], [410, 456, 430])
        self.assertEqual(self.peak("101")[0], 456)
        self.assertIsNotNone(self.peak("101")[1])

    def test_periods_without_games_are_skipped(self):
        client = FakeClient({(101, MAY): 300.0})
        service = ProfileBgaPeakEloService(db_path=self.db_path, client=client)

        self.assertEqual(service.update_player("101")["value"], 300)

        empty = service.update_player("102")
        self.assertTrue(empty["ok"])
        self.assertEqual(empty["status"], "no_games")
        self.assertIsNone(self.peak("102")[0])

    def test_failed_period_does_not_write_partial_value(self):
        client = FakeClient({(101, JAN): 500.0, (101, MAY): EloMaxApiError("API HTTP 500: boom")})
        service = ProfileBgaPeakEloService(db_path=self.db_path, client=client)

        result = service.update_player("101")

        self.assertFalse(result["ok"])
        self.assertIn("May-Aug", result["message"])
        self.assertEqual(len(client.calls), 2)
        self.assertEqual(self.peak("101"), (None, None))

    def test_dry_run_does_not_write(self):
        client = FakeClient({(101, JAN): 500.0})
        service = ProfileBgaPeakEloService(db_path=self.db_path, client=client, dry_run=True)

        self.assertEqual(service.update_player("101")["value"], 500)
        self.assertEqual(self.peak("101"), (None, None))

    def test_unknown_and_deleted_profiles_fail(self):
        service = ProfileBgaPeakEloService(db_path=self.db_path, client=FakeClient({}))

        self.assertEqual(service.update_player("999")["message"], "Profile not found")
        self.assertEqual(service.update_player("104")["message"], "Profile not found")
        self.assertIn("numeric", service.update_player("abc")["message"])

    def test_selects_players_by_gg_rank(self):
        service = ProfileBgaPeakEloService(db_path=self.db_path, client=FakeClient({}))

        self.assertEqual(service.select_player_ids_by_gg_rank(2, 4), ["102", "103"])

    def test_run_reports_batches_and_stops_after_consecutive_failures(self):
        client = FakeClient({(101, JAN): 500.0, (101, MAY): 510.0, (101, SEP): 505.0})
        service = ProfileBgaPeakEloService(db_path=self.db_path, client=client)
        events = []

        summary = service.run(
            player_ids=["101", "998", "999", "102"],
            batch_size=2,
            stop_after_consecutive_failures=2,
            on_batch=events.append,
        )

        self.assertEqual([event["batch"] for event in events], [1, 2])
        self.assertEqual(summary["processed"], 3)
        self.assertEqual(summary["updated"], 1)
        self.assertEqual(summary["failed"], 2)
        self.assertTrue(summary["stopped_early"])
        self.assertFalse(summary["ok"])

    def test_normalizes_player_id_lists(self):
        self.assertEqual(normalize_player_ids(["101, 102", "102;103\n104", ""]), ["101", "102", "103", "104"])


class EloMaxApiClientTest(unittest.TestCase):
    def test_parses_best_table(self):
        self.assertEqual(parse_elo_max_response('{"best_table": {"elo_after": 1755.5}}'), 455.5)
        self.assertIsNone(parse_elo_max_response('{"best_table": null}'))
        with self.assertRaises(EloMaxApiError):
            parse_elo_max_response('{"status": "error", "message": "bad id"}')

    def test_retries_transient_errors_and_sends_period(self):
        session = FakeSession([
            FakeResponse(429, '{"retry_after": 7}'),
            FakeResponse(200, '{"best_table": {"elo_after": 1800}}'),
        ])
        sleeps = []
        client = EloMaxApiClient(
            base_url="https://example.test/",
            token="secret",
            min_interval_ms=0,
            session=session,
            sleep=sleeps.append,
        )

        self.assertEqual(client.fetch_max_elo(101, JAN, MAY), 500.0)
        self.assertEqual(sleeps, [7.0])
        url, kwargs = session.calls[0]
        self.assertEqual(url, "https://example.test/get-elo-max")
        self.assertEqual(kwargs["json"], {"id": 101, "start_date": JAN, "end_date": MAY})
        self.assertEqual(kwargs["headers"], {"Authorization": "Bearer secret"})

    def test_non_transient_error_is_not_retried(self):
        session = FakeSession([FakeResponse(400, "bad request")])
        client = EloMaxApiClient(base_url="https://x", token="t", min_interval_ms=0, session=session, sleep=lambda _s: None)

        with self.assertRaisesRegex(EloMaxApiError, "API HTTP 400"):
            client.fetch_max_elo(101, JAN, MAY)
        self.assertEqual(len(session.calls), 1)


if __name__ == "__main__":
    unittest.main()
