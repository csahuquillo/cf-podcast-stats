"""Read private R2 Logpush batches and return aggregate podcast metrics."""

import gzip
import hashlib
import ipaddress
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from math import ceil
from typing import Optional


# Browsers preload a player by requesting the whole file and dropping the connection after the
# first 2-3 MB, which already exceeds one minute of audio. Require clearly more than that buffer.
BROWSER_MINIMUM_BYTES = 5 * 1024 * 1024
# One minute at 256 kbps, for episodes whose RSS duration is missing or zero.
FALLBACK_MINIMUM_BYTES = 1_920_000


@dataclass
class Report:
    episodes: Counter = field(default_factory=Counter)
    cache: Counter = field(default_factory=Counter)
    partial: int = 0
    downloads: Counter = field(default_factory=Counter)
    audience: int = 0
    apps: Counter = field(default_factory=Counter)
    countries: Counter = field(default_factory=Counter)
    request_apps: Counter = field(default_factory=Counter)
    request_countries: Counter = field(default_factory=Counter)
    days: Counter = field(default_factory=Counter)
    excluded: int = 0
    probes: int = 0
    below_threshold: int = 0
    missing_metadata: int = 0
    browser_preloads: int = 0
    watch_copies: int = 0
    first_request: Optional[datetime] = None
    last_request: Optional[datetime] = None


def minimum_bytes(size, duration):
    """Approximate one minute of the episode using its average bitrate."""
    try:
        parts = [int(part) for part in duration.split(":")]
        size = int(size)
    except (AttributeError, TypeError, ValueError):
        return None
    if not 1 <= len(parts) <= 3 or min(parts) < 0:
        return None
    seconds = sum(part * 60 ** i for i, part in enumerate(reversed(parts)))
    if size > 0 and seconds > 0:
        return min(size, ceil(60 * size / seconds))
    return None


def r2_records(account, bucket, prefix, token, cutoff, end):
    if not re.fullmatch(r"[a-f0-9]{32}", account) or not re.fullmatch(r"[a-z0-9-]{3,64}", bucket):
        raise RuntimeError("Account ID and private R2 Logpush bucket are required")
    endpoint = f"https://api.cloudflare.com/client/v4/accounts/{account}/r2/buckets/{bucket}/objects"
    headers = {"Authorization": f"Bearer {token}"}
    day = cutoff.date()
    while day <= end.date():
        params = {"prefix": f"{prefix.rstrip('/')}/{day:%Y%m%d}/", "per_page": 1000}
        cursors = set()
        while True:
            request = urllib.request.Request(f"{endpoint}?{urllib.parse.urlencode(params)}", headers=headers)
            with urllib.request.urlopen(request, timeout=30) as response:
                page = json.load(response)
            if not page.get("success"):
                raise RuntimeError("Cloudflare R2 failed to list Logpush batches")
            for entry in page["result"]:
                key = urllib.parse.quote(entry["key"], safe="")
                request = urllib.request.Request(f"{endpoint}/{key}", headers=headers)
                try:
                    with urllib.request.urlopen(request, timeout=30) as response:
                        yield from batch_records(response.read())
                except urllib.error.HTTPError as error:
                    if error.code == 404:
                        raise RuntimeError("A Logpush batch expired during the report") from None
                    raise
            info = page.get("result_info") or {}
            if not info.get("is_truncated"):
                break
            cursor = info.get("cursor")
            if not cursor or cursor in cursors:
                raise RuntimeError("Cloudflare R2 did not advance the Logpush listing")
            cursors.add(cursor)
            params["cursor"] = cursor
        day += timedelta(days=1)


def s3_records(account, bucket, prefix, token, key_id, cutoff, end):
    """Use R2's S3 API for credentials scoped to a single bucket."""
    import boto3
    from botocore.config import Config

    if not re.fullmatch(r"[a-f0-9]{32}", account) or not re.fullmatch(r"[a-f0-9]{32}", key_id):
        raise RuntimeError("Account ID and R2 access key ID must be 32 hexadecimal characters")
    client = boto3.client(
        "s3", endpoint_url=f"https://{account}.r2.cloudflarestorage.com", region_name="auto",
        aws_access_key_id=key_id, aws_secret_access_key=hashlib.sha256(token.encode()).hexdigest(),
        config=Config(connect_timeout=10, read_timeout=30, retries={"max_attempts": 2}),
    )
    paginator = client.get_paginator("list_objects_v2")
    day = cutoff.date()
    while day <= end.date():
        for page in paginator.paginate(Bucket=bucket, Prefix=f"{prefix.rstrip('/')}/{day:%Y%m%d}/"):
            for entry in page.get("Contents", ()):
                response = client.get_object(Bucket=bucket, Key=entry["Key"])
                with closing(response["Body"]) as stream:
                    yield from batch_records(stream.read())
        day += timedelta(days=1)


def batch_records(body):
    if body.startswith(b"\x1f\x8b"):
        body = gzip.decompress(body)
    for line in body.splitlines():
        if line.strip():
            yield json.loads(line)


def summarize(records, cutoff, end, host, episode_regex, thresholds, ua_family, bot, exclude_ips,
              browser="Web browser", sizes=None):
    """Count HTTP activity and deduplicate qualifying deliveries in memory."""
    report = Report()
    sizes = sizes or {}
    seen_requests = set()
    last_download = {}
    candidates = []
    salt = os.urandom(32)
    for row in records:
        if (row.get("ClientRequestHost") != host or row.get("ClientRequestMethod") != "GET"
                or row.get("ClientRequestSource") != "eyeball" or row.get("EdgeResponseStatus") not in (200, 206)):
            continue
        path = row["ClientRequestPath"]
        match = re.search(episode_regex, path)
        if not path.startswith("/episodes/") or not path.endswith(".mp3") or not match:
            continue
        timestamp = datetime.fromisoformat(row["EdgeStartTimestamp"].replace("Z", "+00:00")).astimezone(timezone.utc)
        if not cutoff <= timestamp < end:
            continue
        ray = row["RayID"]
        if ray in seen_requests:
            continue
        seen_requests.add(ray)
        episode = match.group(1)
        report.episodes[episode] += 1
        report.cache[(row.get("CacheCacheStatus") or "sin estado").upper()] += 1
        report.partial += row["EdgeResponseStatus"] == 206
        report.days[timestamp.date()] += 1
        report.first_request = min(report.first_request or timestamp, timestamp)
        report.last_request = max(report.last_request or timestamp, timestamp)
        agent = row.get("ClientRequestUserAgent") or ""
        ip = row.get("ClientIP") or ""
        app = ua_family(agent) if agent else "Sin agente"
        is_health_check = agent.startswith("cf-podcast-stats/")
        if is_health_check:
            app = "Prueba técnica"
        country = (row.get("ClientCountry") or "").upper()
        if not re.fullmatch(r"[A-Z]{2}", country) or country == "XX":
            country = "??"
        report.request_apps[app] += 1
        report.request_countries[country] += 1
        if not ip or not agent or ip in exclude_ips or app == bot or is_health_check:
            report.excluded += 1
            continue
        try:
            address = ipaddress.ip_address(ip)
        except ValueError:
            report.excluded += 1
            continue
        body_bytes = row.get("EdgeResponseBodyBytes") or 0
        if body_bytes <= 2:
            report.probes += 1
            continue
        if agent.lower().startswith("atc/"):
            # Apple Watch sync repeats the iPhone download; the IAB guidelines exclude it.
            report.watch_copies += 1
            continue
        threshold = thresholds.get(episode)
        if threshold is None:
            report.missing_metadata += 1
            continue
        if body_bytes < threshold:
            report.below_threshold += 1
            continue
        size = sizes.get(episode, BROWSER_MINIMUM_BYTES)
        if app == browser and body_bytes < min(size, BROWSER_MINIMUM_BYTES):
            report.browser_preloads += 1
            continue
        key = address.packed[:8] if address.version == 6 else address.packed
        identity = hashlib.blake2b(key + agent.encode(), key=salt, digest_size=16).digest()
        candidates.append((timestamp, episode, identity, app, country))

    audience = set()
    for timestamp, episode, identity, app, country in sorted(candidates):
        key = (episode, identity)
        previous = last_download.get(key)
        if previous is not None and timestamp - previous < timedelta(hours=24):
            continue
        last_download[key] = timestamp
        audience.add(identity)
        report.downloads[episode] += 1
        report.apps[app] += 1
        report.countries[country] += 1
    report.audience = len(audience)
    return report
