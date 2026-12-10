import unittest
from collections import Counter
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import op3_report


SHOW = "a" * 32
START = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)
END = START + timedelta(days=7)


def record(when, episode_id="ep-118", title="power-automate"):
    return {"time": when.isoformat(), "showUuid": SHOW, "episodeId": episode_id,
            "url": f"https://audio.example.com/{title}.mp3"}


class OP3ReportTests(unittest.TestCase):
    def test_reads_all_pages_for_window_and_labels_episodes(self):
        requests = []
        responses = iter([
            {"rows": [record(START), record(END)], "continuationToken": "next"},
            {"rows": [record(START + timedelta(days=2)), record(START + timedelta(days=3), "ep-117"),
                      record(START + timedelta(days=4), "")]},
            {"showUuid": SHOW, "episodes": [{"id": "ep-118", "title": "Power Automate"}]},
        ])

        def retrieve(path, params, token):
            requests.append((path, dict(params), token))
            return next(responses)

        with patch.object(op3_report, "_read_json", side_effect=retrieve):
            result = op3_report.fetch_downloads(SHOW, START, END, "example")

        self.assertEqual(result.by_episode, Counter({"ep-118": 2, "ep-117": 1, "": 1}))
        self.assertEqual(result.titles, {"ep-118": "Power Automate", "ep-117": "power automate"})
        self.assertEqual(result.first, START)
        self.assertEqual(result.last, START + timedelta(days=4))
        self.assertEqual(requests[0][0], f"downloads/show/{SHOW}")
        self.assertEqual(requests[0][1]["bots"], "exclude")
        self.assertEqual(requests[0][1]["start"], "2026-12-03T12:00:00.000Z")
        self.assertEqual(requests[0][1]["end"], "2026-12-10T12:00:00.000Z")
        self.assertEqual(requests[1][1]["continuationToken"], "next")
        self.assertEqual(requests[2], (f"shows/{SHOW}", {"episodes": "include"}, "example"))

    def test_repeated_continuation_does_not_return_partial_counts(self):
        page = {"rows": [record(START)], "continuationToken": "repeated"}
        with patch.object(op3_report, "_read_json", return_value=page):
            with self.assertRaisesRegex(op3_report.OP3Error, "paginación"):
                op3_report.fetch_downloads(SHOW, START, END)

    def test_preserves_counts_when_titles_are_unavailable(self):
        with patch.object(op3_report, "_read_json", side_effect=[
            {"rows": [record(START)]}, op3_report.OP3Error("respuesta HTTP 503"),
        ]):
            result = op3_report.fetch_downloads(SHOW, START, END)
        self.assertEqual(result.by_episode, Counter({"ep-118": 1}))
        self.assertEqual(result.titles["ep-118"], "power automate")
