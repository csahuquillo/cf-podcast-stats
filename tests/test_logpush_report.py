import gzip
import io
import json
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import logpush_report
import op3_report


START = datetime(2026, 12, 10, tzinfo=timezone.utc)


def request(ray, hour, **extra):
    row = {
        "RayID": ray, "EdgeStartTimestamp": (START + timedelta(hours=hour)).isoformat(),
        "ClientRequestHost": "podcast.example.com", "ClientRequestSource": "eyeball",
        "ClientRequestPath": "/episodes/example.mp3", "ClientRequestMethod": "GET",
        "EdgeResponseStatus": 206, "EdgeResponseBodyBytes": 1024, "CacheCacheStatus": "hit",
        "ClientIP": "2001:db8::1", "ClientRequestUserAgent": "Podcast client", "ClientCountry": "es",
    }
    return row | extra


class LogpushReportTests(unittest.TestCase):
    def test_counts_cache_and_deduplicates_24_hours_across_midnight(self):
        first = request("first", 23)
        records = [
            request("later", 47),
            request("repeat", 25, ClientIP="2001:db8::2"),
            request("short", 26, CacheCacheStatus="miss", EdgeResponseBodyBytes=60),
            request("probe", 27, ClientRequestUserAgent="cf-podcast-stats/1.0"),
            request("bot", 28, ClientRequestUserAgent="KnownBot"),
            request("unknown", 29, ClientRequestPath="/episodes/unknown.mp3"),
            request("outside", 50),
            request("head", 23, ClientRequestMethod="HEAD"),
            first, first,
        ]
        report = logpush_report.summarize(
            records, START, START + timedelta(hours=49), "podcast.example.com",
            r"/([^/]+?)\.mp3", {"example": 1000},
            lambda agent: "bot" if agent == "KnownBot" else "App", "bot", set(),
        )
        self.assertEqual(sum(report.episodes.values()), 7)
        self.assertEqual(report.cache, {"HIT": 6, "MISS": 1})
        self.assertEqual(report.partial, 7)
        self.assertEqual(report.downloads, {"example": 2})
        self.assertEqual(report.audience, 1)
        self.assertEqual(report.countries, {"ES": 2})
        self.assertEqual(report.excluded, 2)
        self.assertEqual(report.below_threshold, 1)
        self.assertEqual(report.missing_metadata, 1)
        self.assertEqual(report.request_apps, {"App": 5, "bot": 1, "Prueba técnica": 1})
        self.assertEqual(report.request_countries, {"ES": 7})

    def test_ignores_browser_preloads_and_apple_watch_copies(self):
        import weekly_report

        safari = "Mozilla/5.0 (iPhone) AppleWebKit/605.1.15 Safari/604.1"
        megabyte = 1024 * 1024
        records = [
            request("preload", 1, ClientRequestUserAgent=safari, EdgeResponseBodyBytes=2 * megabyte),
            request("played", 2, ClientRequestUserAgent=safari, EdgeResponseBodyBytes=6 * megabyte),
            request("short-episode", 2, ClientRequestUserAgent=safari, EdgeResponseBodyBytes=3 * megabyte,
                    ClientRequestPath="/episodes/short.mp3"),
            request("phone", 3, ClientRequestUserAgent="Podcasts/4027 CFNetwork/3896", EdgeResponseBodyBytes=2 * megabyte),
            request("watch", 3, ClientRequestUserAgent="atc/1.0 watchOS/27.3", EdgeResponseBodyBytes=50 * megabyte),
        ]
        report = logpush_report.summarize(
            records, START, START + timedelta(hours=5), "podcast.example.com", r"/([^/]+?)\.mp3",
            {"example": megabyte, "short": megabyte}, weekly_report.ua_family, weekly_report.BOT, set(),
            sizes={"example": 50 * megabyte, "short": 3 * megabyte},
        )
        self.assertEqual(report.downloads, {"example": 2, "short": 1})
        self.assertEqual(report.browser_preloads, 1)
        self.assertEqual(report.watch_copies, 1)

    def test_zero_rss_duration_uses_the_fallback_threshold(self):
        import weekly_report

        feed = (b'<rss xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd"><channel><item><title>Uno</title>'
                b'<enclosure url="https://podcast.example.com/episodes/uno.mp3" length="9000000"/>'
                b'<itunes:duration>0:00</itunes:duration></item></channel></rss>')
        with patch.object(weekly_report, "FEED_URL", "https://example.com/feed"), \
                patch.object(weekly_report, "EPISODE_RE", r"/([^/]+?)\.mp3"), \
                patch.object(weekly_report.urllib.request, "urlopen", return_value=io.BytesIO(feed)):
            _, thresholds, sizes = weekly_report.logpush_episode_metadata()
        self.assertEqual(thresholds, {"uno": logpush_report.FALLBACK_MINIMUM_BYTES})
        self.assertEqual(sizes, {"uno": 9000000})

    def test_report_explains_why_requests_did_not_qualify(self):
        import weekly_report

        end = START + timedelta(hours=5)
        records = [
            request("curl", 1, ClientRequestUserAgent="curl/8"),
            request("range-check", 2, EdgeResponseBodyBytes=2),
        ]
        report = logpush_report.summarize(
            records, START, end, "podcast.example.com", r"/([^/]+?)\.mp3",
            {"example": 1000}, weekly_report.ua_family, weekly_report.BOT, set(),
        )
        self.assertEqual(report.probes, 1)
        self.assertEqual(report.excluded, 1)
        self.assertFalse(report.downloads)
        html = weekly_report.build_logpush_html(report, START, end, {"example": "Título <ejemplo>"}, START)
        self.assertIn("Sin descargas medibles en el periodo.", html)
        self.assertIn("1 con respuestas de hasta dos bytes", html)
        self.assertIn("Bots y rastreadores", html)
        self.assertIn("Título &lt;ejemplo&gt;", html)

    def test_shows_op3_downloads_below_cloudflare_traffic(self):
        import weekly_report

        end = START + timedelta(hours=5)
        report = logpush_report.Report()
        report.episodes["cloudflare-episode"] = 643
        report.cache["HIT"] = 600
        op3 = op3_report.Downloads()
        op3.by_episode["op3-episode"] = 124
        op3.titles["op3-episode"] = "Power Automate <OP3>"
        op3.first = START
        op3.last = end
        html = weekly_report.build_logpush_html(report, START, end, {}, START, op3=op3)
        before, after = html.split("Descargas según OP3, por episodio")
        self.assertIn("643", before)
        self.assertIn("600", before)
        self.assertIn("124 descargas", after)
        self.assertIn("Power Automate &lt;OP3&gt;", after)
        self.assertNotIn("643", after)
        degraded = weekly_report.build_logpush_html(report, START, end, {}, START, op3_unavailable=True)
        self.assertIn("La API de OP3 no devolvió datos utilizables", degraded)
        self.assertIn("643", degraded)

    def test_reads_gzip_and_identity_responses_across_r2_pages(self):
        row = {"test": 1}
        line = json.dumps(row).encode() + b"\n"
        def page(key, info):
            return io.BytesIO(json.dumps({
                "success": True, "result": [{"key": key}], "result_info": info,
            }).encode())

        pages = [
            page("http-requests/20261210/a.gz", {"is_truncated": True, "cursor": "next+page"}),
            io.BytesIO(gzip.compress(line)),
            page("http-requests/20261210/b.gz", {"is_truncated": False}),
            io.BytesIO(line),
        ]
        with patch.object(logpush_report.urllib.request, "urlopen", side_effect=pages) as open_url:
            records = list(logpush_report.r2_records(
                "a" * 32, "private-bucket", "http-requests", "example-token",
                START, START + timedelta(hours=1),
            ))
        self.assertEqual(records, [row, row])
        first_url = open_url.call_args_list[0].args[0].full_url
        next_url = open_url.call_args_list[2].args[0].full_url
        self.assertEqual(parse_qs(urlsplit(first_url).query)["prefix"], ["http-requests/20261210/"])
        self.assertEqual(parse_qs(urlsplit(next_url).query)["cursor"], ["next+page"])

    def test_minimum_bytes_handles_seconds_hms_and_invalid_metadata(self):
        self.assertEqual(logpush_report.minimum_bytes("1000000", "120"), 500000)
        self.assertEqual(logpush_report.minimum_bytes("1000000", "0:02:00"), 500000)
        self.assertEqual(logpush_report.minimum_bytes("600", "00:20"), 600)
        self.assertIsNone(logpush_report.minimum_bytes("600", "unknown"))
