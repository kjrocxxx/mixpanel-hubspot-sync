"""
MIXPANEL -> HUBSPOT LEAD ACTIVITY SYNC
---------------------------------------------------
Daily sync of Mixpanel product events into HubSpot as:
  - Individual custom behavioral events (high-value actions) - fetched via
    the raw Export API, filtered server-side to just INDIVIDUAL_EVENTS via
    the `event` query param, so Mixpanel does the filtering, not us.
  - Aggregated contact properties (high-frequency usage counters) - computed
    server-side via Mixpanel's JQL API as a per-user count for each of
    AGGREGATE_EVENTS, instead of pulling every raw row client-side (some of
    these events run in the very high daily volume).

Runs via GitHub Actions on a daily schedule (see .github/workflows/sync.yml).
Dedup ledger and email cache persist as JSON files in data/, committed back
to the repo by the workflow after each run.

Required environment variables (set as GitHub Secrets):
  MIXPANEL_PROJECT_ID
  MIXPANEL_SA_USERNAME
  MIXPANEL_SA_SECRET
  HUBSPOT_PRIVATE_APP_TOKEN
  HUBSPOT_CUSTOM_EVENT_NAME
"""

import base64
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

# ============ CONFIG ============
MIXPANEL_PROJECT_ID = os.environ["MIXPANEL_PROJECT_ID"]
MIXPANEL_SA_USERNAME = os.environ["MIXPANEL_SA_USERNAME"]
MIXPANEL_SA_SECRET = os.environ["MIXPANEL_SA_SECRET"]
HUBSPOT_PRIVATE_APP_TOKEN = os.environ["HUBSPOT_PRIVATE_APP_TOKEN"]
HUBSPOT_CUSTOM_EVENT_NAME = os.environ["HUBSPOT_CUSTOM_EVENT_NAME"]

LOOKBACK_DAYS = 1  # 1-day rolling window per run, see README for why

# processed_ids.json only ever needs to cover the overlap between two
# consecutive runs' export windows (~LOOKBACK_DAYS+1 days) - an insert_id
# older than that can never be re-fetched again, so it's pure dead weight.
# Without pruning this grows unboundedly forever and eventually exceeds
# GitHub's 100MB per-file push limit (which is what happened before this
# was added - the ledger had grown to a very large size, many from the old
# design that also dedup'd aggregate/skip-tier events that never needed it).
PROCESSED_ID_RETENTION_DAYS = 3

DATA_DIR = Path(__file__).parent / "data"
PROCESSED_IDS_FILE = DATA_DIR / "processed_ids.json"
EMAIL_CACHE_FILE = DATA_DIR / "email_cache.json"

# Rolling usage counters (7-day, 14-day, ...), built from the SAME daily JQL
# result already computed for the 24h counters - no extra ongoing query
# needed. Each run stores today's per-user counts here, keyed by date, and
# sums whatever falls within each window below to get that window's total.
# See backfill_daily_aggregate_counts() for the one-time historical seed.
DAILY_AGGREGATE_COUNTS_FILE = DATA_DIR / "daily_aggregate_counts.json"

# Event tiering - adjust freely based on your product's actual event names.
# "An Voice Selected" is deliberately not synced at all: confirmed via
# Mixpanel export that it never carries a resolvable email/identity (it
# fires pre-authentication), so there's no HubSpot contact to attach it to.
INDIVIDUAL_EVENTS = {
    "Sign Up Success Backend",
    "Export Success",
    "Download",
    "Create Project Success",
    "Build Project Success",
    "Import Text Success",
    "Upgrade Popup",
}

AGGREGATE_EVENTS = {
    "API Request Success",
    "Generate Audio",
    "Voice Try",
    "Page View",
}

# Maps Mixpanel event name -> HubSpot contact property internal name.
# These properties must already exist on the Contact object in HubSpot -
# see the HubSpot Setup Checklist in README.md.
AGGREGATE_PROPERTY_MAP = {
    "API Request Success": "api_request_success_count_24h",
    "Generate Audio": "generate_audio_count_24h",
    "Voice Try": "voice_try_count_24h",
    "Page View": "page_view_count_24h",
}

# Same events, rolling totals over longer windows than the 24h counters
# above. Window length in days -> {Mixpanel event name: HubSpot property
# name}. Add another entry here (e.g. 30: {...}) for another window - the
# daily-snapshot ledger and retention/pruning in main() adapt automatically,
# since MAX_ROLLING_WINDOW_DAYS is derived from this dict's keys. Every
# property referenced here must already exist on the Contact object in
# HubSpot - see the HubSpot Setup Checklist.
ROLLING_WINDOW_PROPERTY_MAPS = {
    7: {
        "API Request Success": "api_request_success_count_7d",
        "Generate Audio": "generate_audio_count_7d",
        "Voice Try": "voice_try_count_7d",
        "Page View": "page_view_count_7d",
    },
    14: {
        "API Request Success": "api_request_success_count_14d",
        "Generate Audio": "generate_audio_count_14d",
        "Voice Try": "voice_try_count_14d",
        "Page View": "page_view_count_14d",
    },
}
MAX_ROLLING_WINDOW_DAYS = max(ROLLING_WINDOW_PROPERTY_MAPS)

MIXPANEL_AUTH = base64.b64encode(
    f"{MIXPANEL_SA_USERNAME}:{MIXPANEL_SA_SECRET}".encode()
).decode()

HUBSPOT_HEADERS = {
    "Authorization": f"Bearer {HUBSPOT_PRIVATE_APP_TOKEN}",
    "Content-Type": "application/json",
}


# ============ LEDGER HELPERS ============
def load_json(path, default):
    if path.exists():
        with open(path, "r") as f:
            return json.load(f)
    return default


def save_json(path, data):
    DATA_DIR.mkdir(exist_ok=True)
    with open(path, "w") as f:
        json.dump(data, f, indent=2)


# ============ MIXPANEL EXPORT (INDIVIDUAL EVENTS) ============
def fetch_mixpanel_events(from_date, to_date, event_names):
    """
    Raw Export API, filtered server-side to just `event_names` via the
    `event` query param (a JSON array) - Mixpanel does the filtering before
    sending data, instead of us pulling every event for the day and
    discarding most of it client-side. Used only for INDIVIDUAL_EVENTS,
    which need real per-event rows ($insert_id, time, distinct_id) for the
    HubSpot Custom Behavioral Event timeline - AGGREGATE_EVENTS are handled
    entirely server-side via JQL instead (see fetch_aggregate_counts).
    """
    url = "https://data.mixpanel.com/api/2.0/export/"
    params = {
        "project_id": MIXPANEL_PROJECT_ID,
        "from_date": from_date.strftime("%Y-%m-%d"),
        "to_date": to_date.strftime("%Y-%m-%d"),
        "event": json.dumps(sorted(event_names)),
    }
    headers = {"Authorization": f"Basic {MIXPANEL_AUTH}"}

    # stream=True + iter_lines() below avoids ever buffering the full export
    # into memory as one string. resp.text was previously used here, which
    # forces requests to hold the entire raw response AND its fully decoded
    # string simultaneously - for a high-volume day this exceeded the GitHub
    # Actions runner's memory (MemoryError in requests.models.Response.text),
    # which was silently failing every scheduled run.
    resp = requests.get(url, params=params, headers=headers, timeout=120, stream=True)
    if resp.status_code != 200:
        raise RuntimeError(f"Mixpanel export failed ({resp.status_code}): {resp.text[:500]}")

    events = []
    # Mixpanel returns newline-delimited JSON. Real event properties can
    # occasionally contain literal embedded newlines, so a naive line-split
    # can break JSON parsing. We parse leniently: try each line, and if it
    # fails, try merging with the next line before giving up on it.
    buffer = ""
    for raw_line in resp.iter_lines():
        line = raw_line.decode("utf-8", errors="replace")
        candidate = (buffer + line) if buffer else line
        if not candidate.strip():
            continue
        try:
            events.append(json.loads(candidate))
            buffer = ""
        except json.JSONDecodeError:
            buffer = candidate + "\n"  # try again with next line appended
    return events


# ============ MIXPANEL JQL (AGGREGATE EVENT COUNTS) ============
# JQL is part of Mixpanel's Query API (60 queries/hour, 5 concurrent - see
# https://docs.mixpanel.com/reference/rate-limits) and is officially "in
# maintenance mode": Mixpanel recommends against new usage in favor of the
# Query API / Core Reports (https://docs.mixpanel.com/reference/query-jql).
# It's used here anyway because those alternatives return aggregate totals
# or breakdowns by property value, not a per-distinct_id breakdown - which
# is exactly what per-contact counters need. If Mixpanel ever removes JQL,
# this is the one function that will need replacing.
JQL_SCRIPT = """
function main() {
  return Events({
    from_date: params.from_date,
    to_date: params.to_date,
    event_selectors: _.map(params.events, function(e) { return {event: e}; })
  }).groupBy(["distinct_id", "name"], mixpanel.reducer.count());
}
"""


def fetch_aggregate_counts(from_date, to_date):
    """
    Computes a per-user event count for each of AGGREGATE_EVENTS entirely
    server-side via JQL, instead of pulling every raw row client-side (some
    of these events run in the very high daily volume). Returns
    {distinct_id: {event_name: count}}.

    These counts are a fresh snapshot of the current LOOKBACK_DAYS window
    computed directly from Mixpanel's own event store on every run, so
    there's no dedup ledger for this path - update_contact_counters()
    overwrites the HubSpot properties each run rather than accumulating.
    """
    url = "https://mixpanel.com/api/query/jql"
    headers = {"Authorization": f"Basic {MIXPANEL_AUTH}"}
    params = {"project_id": MIXPANEL_PROJECT_ID}
    body = {
        "script": JQL_SCRIPT,
        "params": json.dumps(
            {
                "from_date": from_date.strftime("%Y-%m-%d"),
                "to_date": to_date.strftime("%Y-%m-%d"),
                "events": sorted(AGGREGATE_EVENTS),
            }
        ),
    }

    # Mixpanel force-times-out a JQL query after 2 minutes server-side (see
    # module comment above) - timeout here is set comfortably past that so
    # we never cut off a legitimate in-flight query before Mixpanel does.
    resp = requests.post(url, params=params, data=body, headers=headers, timeout=150)
    if resp.status_code != 200:
        raise RuntimeError(f"JQL aggregate query failed ({resp.status_code}): {resp.text[:500]}")

    aggregates = {}
    for row in resp.json():
        distinct_id, event_name = row["key"]
        if not distinct_id:
            continue
        aggregates.setdefault(distinct_id, {})[event_name] = row["value"]
    return aggregates


# One-time historical seed for the rolling-window counters (see
# ROLLING_WINDOW_PROPERTY_MAPS / DAILY_AGGREGATE_COUNTS_FILE above). Same
# query shape as JQL_SCRIPT, but with an extra day-bucket key so a single
# call returns a day-by-day breakdown instead of needing one call per
# historical day.
ROLLING_BACKFILL_JQL_SCRIPT = """
function main() {
  return Events({
    from_date: params.from_date,
    to_date: params.to_date,
    event_selectors: _.map(params.events, function(e) { return {event: e}; })
  }).groupBy(
    ["distinct_id", "name", mixpanel.numeric_bucket("time", mixpanel.daily_time_buckets)],
    mixpanel.reducer.count()
  );
}
"""


def backfill_daily_aggregate_counts(to_date, days):
    """
    Seeds data/daily_aggregate_counts.json with `days` days of history in a
    single JQL call, so the rolling-window counters (7d, 14d, ...) are
    accurate immediately instead of growing in over time. Pass at least
    MAX_ROLLING_WINDOW_DAYS to cover every configured window in one go.
    Writes the ledger and returns - doesn't touch individual events or
    HubSpot at all.

    Meant to be run once, via the workflow's `backfill_days`
    workflow_dispatch input - the regular daily run (main()) maintains every
    window itself from there by adding new days and dropping old ones.
    Re-running this later would simply overwrite the ledger with a fresh
    N-day snapshot, which is harmless but pointless once the window is
    already warm.

    Day boundaries come from Mixpanel's own bucketing, in the project's
    timezone rather than UTC - for a multi-day rolling sum this coarseness
    is an acceptable tradeoff, consistent with how every other date window
    in this script is a plain date string rather than an exact timestamp.
    """
    from_date = to_date - timedelta(days=days)
    url = "https://mixpanel.com/api/query/jql"
    headers = {"Authorization": f"Basic {MIXPANEL_AUTH}"}
    params = {"project_id": MIXPANEL_PROJECT_ID}
    body = {
        "script": ROLLING_BACKFILL_JQL_SCRIPT,
        "params": json.dumps(
            {
                "from_date": from_date.strftime("%Y-%m-%d"),
                "to_date": to_date.strftime("%Y-%m-%d"),
                "events": sorted(AGGREGATE_EVENTS),
            }
        ),
    }

    resp = requests.post(url, params=params, data=body, headers=headers, timeout=150)
    if resp.status_code != 200:
        raise RuntimeError(f"JQL backfill query failed ({resp.status_code}): {resp.text[:500]}")

    daily_counts = {}
    for row in resp.json():
        distinct_id, event_name, day_bucket_ms = row["key"]
        if not distinct_id:
            continue
        date_str = datetime.fromtimestamp(day_bucket_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
        daily_counts.setdefault(date_str, {}).setdefault(distinct_id, {})[event_name] = row["value"]

    save_json(DAILY_AGGREGATE_COUNTS_FILE, daily_counts)
    print(f"Backfilled {len(daily_counts)} days of daily aggregate counts: {sorted(daily_counts)}")


# ============ EMAIL RESOLUTION (Mixpanel Engage/People API) ============
# The Engage endpoint is part of Mixpanel's Query API, which is hard-capped
# at 60 queries/hour and 5 concurrent per project - see
# https://docs.mixpanel.com/reference/rate-limits. Batching keeps us under
# that ceiling: Mixpanel doesn't document a max distinct_ids array size, so
# ENGAGE_BATCH_SIZE is set high to keep total query count well below 60/hour
# even on high-volume days. output_properties limits the response to just
# the fields below, which Mixpanel's docs note "drastically reduces" query
# time.
ENGAGE_BATCH_SIZE = 1000

# Mixpanel's reserved "$email" People property was confirmed broken (every
# profile had the literal string "undefined", from a client-side bug
# setting it to JS `undefined`). A Mixpanel Cohort Sync webhook (via Make)
# showed a separate custom property literally named "Email" (no $ prefix)
# carrying real, working addresses for the same profiles - so that's tried
# first, with "$email" only as a fallback in case some profiles genuinely
# only have the reserved field set correctly.
EMAIL_PROPERTY_CANDIDATES = ["Email", "$email"]

# Junk values seen in the wild (the literal string "undefined" from the
# $email bug above) should never be treated as a real, sendable email.
_JUNK_EMAIL_VALUES = {"undefined", "null", "none", ""}


def _clean_email(value):
    if not value or not isinstance(value, str):
        return None
    value = value.strip()
    if value.lower() in _JUNK_EMAIL_VALUES or "@" not in value:
        return None
    return value


def resolve_emails_batch(distinct_ids, email_cache):
    """
    Batch-resolve distinct_ids -> email via Mixpanel's Engage API, mutating
    email_cache in place.

    On a successful call (200), every id in that chunk gets a definitive
    cache entry - a real email, or None if the profile genuinely has no
    $email. On a failed call (network error/timeout/non-200), that chunk's
    ids are left OUT of email_cache entirely, so they're retried on a later
    run instead of being permanently blacklisted as "no email" by a transient
    Mixpanel outage.

    If the hourly query quota (429) is hit, remaining chunks are guaranteed
    to fail identically until the quota resets, so resolution stops
    immediately rather than burning through every remaining chunk for
    nothing - whatever's left unresolved is simply picked up on a later run.
    """
    to_resolve = sorted({d for d in distinct_ids if d and d not in email_cache})
    if not to_resolve:
        return

    url = "https://mixpanel.com/api/2.0/engage/"
    headers = {"Authorization": f"Basic {MIXPANEL_AUTH}"}

    for i in range(0, len(to_resolve), ENGAGE_BATCH_SIZE):
        chunk = to_resolve[i : i + ENGAGE_BATCH_SIZE]
        params = {"project_id": MIXPANEL_PROJECT_ID}
        payload = {
            "distinct_ids": json.dumps(chunk),
            "output_properties": json.dumps(EMAIL_PROPERTY_CANDIDATES),
        }

        try:
            resp = requests.post(url, params=params, data=payload, headers=headers, timeout=90)
        except requests.RequestException as e:
            print(f"Engage batch lookup failed for {len(chunk)} ids: {e}", file=sys.stderr)
            continue  # leave this chunk unresolved - retried on a future run

        if resp.status_code == 429:
            remaining = len(to_resolve) - i
            print(
                f"Engage query quota exhausted (429) with {remaining} distinct_ids still "
                f"unresolved - stopping email resolution for this run, will retry next run: "
                f"{resp.text[:300]}",
                file=sys.stderr,
            )
            break  # every remaining chunk will 429 identically - don't waste the run on it

        if resp.status_code != 200:
            print(
                f"Engage batch lookup failed ({resp.status_code}) for {len(chunk)} ids: "
                f"{resp.text[:300]}",
                file=sys.stderr,
            )
            continue  # leave this chunk unresolved - retried on a future run

        body = resp.json()
        results = body.get("results", [])

        found = {}
        for result in results:
            did = result.get("$distinct_id")
            if not did:
                continue
            props = result.get("$properties", {})
            email = None
            for candidate in EMAIL_PROPERTY_CANDIDATES:
                email = _clean_email(props.get(candidate))
                if email:
                    break
            found[did] = email

        matched = sum(1 for d in chunk if d in found)
        with_email = sum(1 for d in chunk if found.get(d))
        # Aggregate counts only - no distinct_ids or emails logged, just how well
        # the response lined up with what we asked for. Temporary while we track
        # down why resolved emails have been coming back empty in production.
        print(
            f"Engage batch diagnostic: requested={len(chunk)} "
            f"api_total={body.get('total')} results_returned={len(results)} "
            f"matched_requested_id={matched} had_email={with_email}",
            file=sys.stderr,
        )

        for did in chunk:
            email_cache[did] = found.get(did)  # definitive: real email, or None if no $email


# ============ HUBSPOT: BATCHED CONTACT UPSERT + EVENT SEND ============
# Both of HubSpot's batch endpoints below cap at 100 inputs per call (the
# contacts batch upsert limit is the binding one - events/v3/send/batch
# documents up to 500, see https://developers.hubspot.com/docs/api-reference
# /events-send-event-completions-v3/batch/post-events-v3-send-batch - but
# there's no reason to run two different batch sizes, so both use the more
# conservative number). Before this, every contact upsert and event send was
# one HTTP call each, sequential and unbatched - at real volume (thousands
# of users once email resolution actually started working) a single run
# was slow, making one round trips. Batching cuts
# that by roughly 100x.
HUBSPOT_BATCH_SIZE = 100


def _format_occurred_at(unix_timestamp):
    return (
        datetime.fromtimestamp(unix_timestamp, tz=timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


# HubSpot's burst rate limit is tight enough (roughly a handful of requests
# per second) that firing dozens of batch calls back-to-back - exactly what
# batching now does - can trip it well within a normal run. HubSpot sends a
# Retry-After header on a 429 and expects it to be honored rather than
# retried immediately: https://blog.hubspot.com/website/http-error-429.
HUBSPOT_MAX_RETRIES = 3
HUBSPOT_DEFAULT_RETRY_SECONDS = 2  # used only if a 429 response has no Retry-After header


def _post_with_retry(url, body, timeout):
    for attempt in range(HUBSPOT_MAX_RETRIES + 1):
        resp = requests.post(url, headers=HUBSPOT_HEADERS, json=body, timeout=timeout)
        if resp.status_code != 429 or attempt == HUBSPOT_MAX_RETRIES:
            return resp
        wait_seconds = float(resp.headers.get("Retry-After", HUBSPOT_DEFAULT_RETRY_SECONDS))
        time.sleep(wait_seconds)
    return resp  # unreachable, but keeps linters happy


def upsert_contacts_batch(properties_by_email):
    """
    Upserts many contacts in as few HTTP calls as possible.
    properties_by_email: {email: {property_name: value, ...}} - an empty
    dict for a given email just ensures the contact exists.
    """
    url = "https://api.hubapi.com/crm/v3/objects/contacts/batch/upsert"
    emails = list(properties_by_email)

    for i in range(0, len(emails), HUBSPOT_BATCH_SIZE):
        chunk = emails[i : i + HUBSPOT_BATCH_SIZE]
        body = {
            "inputs": [
                {
                    "idProperty": "email",
                    "id": email,
                    "properties": {"email": email, **properties_by_email[email]},
                }
                for email in chunk
            ]
        }
        resp = _post_with_retry(url, body, timeout=60)
        if resp.status_code >= 300:
            print(
                f"HubSpot contact batch upsert failed for {len(chunk)} contacts: "
                f"{resp.text[:500]}",
                file=sys.stderr,
            )


def filter_existing_contacts(emails):
    """
    Returns the subset of `emails` that already exist as HubSpot contacts,
    via batch read. This sync should only ever update contacts that HubSpot
    already knows about (e.g. real leads who filled out a form) - it should
    never create a brand-new contact purely from Mixpanel product activity
    (a Page View or API call from someone who was never actually a lead).

    On a failed read call, that chunk's emails are treated as not-existing
    for this run (excluded from any update) - there's no persisted "does
    this contact exist" cache to poison, so this just means those contacts
    are silently skipped this run and reconsidered fresh next time.
    """
    url = "https://api.hubapi.com/crm/v3/objects/contacts/batch/read"
    emails = list(emails)
    existing = set()

    for i in range(0, len(emails), HUBSPOT_BATCH_SIZE):
        chunk = emails[i : i + HUBSPOT_BATCH_SIZE]
        body = {
            "idProperty": "email",
            "properties": ["email"],
            "inputs": [{"id": email} for email in chunk],
        }
        resp = _post_with_retry(url, body, timeout=60)
        if resp.status_code not in (200, 207):
            print(
                f"HubSpot contact batch read failed for {len(chunk)} emails: {resp.text[:500]}",
                file=sys.stderr,
            )
            continue

        for result in resp.json().get("results", []):
            email = result.get("properties", {}).get("email")
            if email:
                existing.add(email)

    return existing


def send_hubspot_events_batch(events):
    """
    Sends many Custom Behavioral Event occurrences in as few HTTP calls as
    possible. events: list of {"email", "occurredAt", "properties"} dicts.
    """
    url = "https://api.hubapi.com/events/v3/send/batch"

    for i in range(0, len(events), HUBSPOT_BATCH_SIZE):
        chunk = events[i : i + HUBSPOT_BATCH_SIZE]
        body = {
            "inputs": [
                {
                    "eventName": HUBSPOT_CUSTOM_EVENT_NAME,
                    "email": evt["email"],
                    "occurredAt": evt["occurredAt"],
                    "properties": evt["properties"],
                }
                for evt in chunk
            ]
        }
        resp = _post_with_retry(url, body, timeout=60)
        if resp.status_code >= 300:
            print(
                f"HubSpot event batch send failed for {len(chunk)} events: {resp.text[:500]}",
                file=sys.stderr,
            )


# ============ MAIN ============
def main():
    # processed_ids maps insert_id -> the date (YYYY-MM-DD) it was recorded,
    # so entries past PROCESSED_ID_RETENTION_DAYS can be pruned every run
    # (see PROCESSED_ID_RETENTION_DAYS above). ISO date strings compare
    # lexicographically the same as chronologically, so plain string
    # comparison is enough to prune - no date parsing needed.
    processed_ids = load_json(PROCESSED_IDS_FILE, {})
    email_cache = load_json(EMAIL_CACHE_FILE, {})
    daily_aggregate_counts = load_json(DAILY_AGGREGATE_COUNTS_FILE, {})

    to_date = datetime.now(timezone.utc)
    from_date = to_date - timedelta(days=LOOKBACK_DAYS)
    today_str = to_date.strftime("%Y-%m-%d")

    # Individual events: raw Export API, filtered server-side to just
    # INDIVIDUAL_EVENTS - Mixpanel never sends us rows for anything else, so
    # there's no client-side "skip tier" left to filter out.
    individual_events = fetch_mixpanel_events(from_date, to_date, INDIVIDUAL_EVENTS)
    print(f"Fetched {len(individual_events)} individual-tier events from Mixpanel")

    relevant_events = []
    distinct_ids_needed = set()
    newly_processed = []
    duplicate_count = 0

    for evt in individual_events:
        props = evt.get("properties", {})
        insert_id = props.get("$insert_id")
        if not insert_id or insert_id in processed_ids:
            duplicate_count += 1
            continue  # skip duplicates or malformed events
        relevant_events.append(evt)
        distinct_ids_needed.add(props.get("distinct_id"))

    # Aggregate events: computed entirely server-side via JQL as a per-user
    # count for each of AGGREGATE_EVENTS - no raw rows pulled client-side, no
    # insert_id dedup needed (each run is a fresh snapshot of the window,
    # overwriting HubSpot properties rather than accumulating).
    aggregates = fetch_aggregate_counts(from_date, to_date)
    distinct_ids_needed.update(aggregates.keys())

    # Feed today's counts into the rolling windows (see
    # ROLLING_WINDOW_PROPERTY_MAPS / DAILY_AGGREGATE_COUNTS_FILE above) and
    # drop anything older than the longest configured window - this is the
    # same data already computed above, no extra JQL query needed.
    daily_aggregate_counts[today_str] = aggregates
    retention_cutoff = (to_date - timedelta(days=MAX_ROLLING_WINDOW_DAYS - 1)).strftime("%Y-%m-%d")
    daily_aggregate_counts = {
        date: counts for date, counts in daily_aggregate_counts.items() if date >= retention_cutoff
    }

    print(
        f"Individual events: {len(relevant_events)} new, {duplicate_count} "
        f"duplicate/already-processed (of {len(individual_events)} fetched). "
        f"Aggregate counts: {len(aggregates)} unique users. "
        f"{len(distinct_ids_needed)} unique distinct_ids need email resolution"
    )

    resolve_emails_batch(distinct_ids_needed, email_cache)

    # Both HubSpot calls are collected here and sent in batches at the end,
    # rather than one HTTP call per contact/event as events are discovered -
    # see the HUBSPOT_BATCH_SIZE comment above for why this matters.
    contact_properties = {}  # email -> {property_name: value, ...}
    events_to_send = []  # [{"email", "occurredAt", "properties"}, ...]

    individual_processed_count = 0
    for evt in relevant_events:
        props = evt.get("properties", {})
        insert_id = props.get("$insert_id")
        event_name = evt.get("event")
        distinct_id = props.get("distinct_id")

        if distinct_id not in email_cache:
            # Email resolution technically failed (network/API error) rather
            # than the user genuinely having no email - leave this event
            # unprocessed so it's retried on a later run instead of being
            # silently and permanently dropped.
            continue

        email = email_cache[distinct_id]
        if email:
            contact_properties.setdefault(email, {})  # ensure contact exists
            events_to_send.append(
                {
                    "email": email,
                    "occurredAt": _format_occurred_at(props["time"]),
                    "properties": {
                        "source_event_name": event_name,
                        "mixpanel_insert_id": props.get("$insert_id", ""),
                        "mixpanel_distinct_id": props.get("distinct_id", ""),
                    },
                }
            )
        newly_processed.append(insert_id)
        individual_processed_count += 1

    aggregate_timeline_sent = 0
    aggregate_rollup_occurred_at = _format_occurred_at(to_date.timestamp())
    for distinct_id, counts in aggregates.items():
        email = email_cache.get(distinct_id)
        if not email:
            continue

        counter_properties = {
            AGGREGATE_PROPERTY_MAP[name]: count
            for name, count in counts.items()
            if name in AGGREGATE_PROPERTY_MAP
        }

        # Rolling-window totals (7d, 14d, ...): sum this user's counts across
        # every day within each window, today included. Only computed for
        # users active today (i.e. already in `aggregates`) - someone active
        # earlier in the window but not today keeps their last-computed
        # totals rather than them being refreshed, same tradeoff the 24h
        # counter already makes.
        for window_days, property_map in ROLLING_WINDOW_PROPERTY_MAPS.items():
            window_cutoff = (to_date - timedelta(days=window_days - 1)).strftime("%Y-%m-%d")
            window_sums = {}
            for date, day_counts in daily_aggregate_counts.items():
                if date < window_cutoff:
                    continue
                for name, count in day_counts.get(distinct_id, {}).items():
                    if name in property_map:
                        window_sums[name] = window_sums.get(name, 0) + count
            counter_properties.update(
                {property_map[name]: total for name, total in window_sums.items()}
            )

        if counter_properties:
            contact_properties.setdefault(email, {}).update(counter_properties)

        # In addition to the running count, log a single timeline entry per
        # user per event type per day if they did it at all - "Page View x1"
        # and "Page View x100,000" both produce exactly one timeline entry,
        # not one per raw occurrence. Deduped via processed_ids (same ledger
        # individual events use) so a same-day re-run can't double-send it,
        # since unlike the count upsert above, sending a timeline event is
        # not itself idempotent.
        for event_name in counts:
            dedup_key = f"agg:{today_str}:{distinct_id}:{event_name}"
            if dedup_key in processed_ids:
                continue
            events_to_send.append(
                {
                    "email": email,
                    "occurredAt": aggregate_rollup_occurred_at,
                    "properties": {
                        "source_event_name": event_name,
                        "mixpanel_insert_id": f"aggregate-rollup:{today_str}",
                        "mixpanel_distinct_id": distinct_id,
                    },
                }
            )
            newly_processed.append(dedup_key)
            aggregate_timeline_sent += 1

    # Only ever update contacts HubSpot already knows about - never create a
    # brand-new one purely from Mixpanel activity. Individual events and
    # aggregate rollups whose email isn't an existing contact are dropped
    # here without unmarking them from newly_processed: same treatment as a
    # user with no resolvable email at all, so they aren't retried forever
    # waiting for a contact that may never be created.
    existing_contacts = filter_existing_contacts(contact_properties.keys())
    contact_properties = {
        email: props for email, props in contact_properties.items() if email in existing_contacts
    }
    events_to_send = [evt for evt in events_to_send if evt["email"] in existing_contacts]

    # Contacts are upserted before events are sent, same ordering as before,
    # since an event references its contact by email and should land after
    # that contact is known to exist.
    upsert_contacts_batch(contact_properties)
    send_hubspot_events_batch(events_to_send)

    for insert_id in newly_processed:
        processed_ids[insert_id] = today_str

    cutoff = (to_date - timedelta(days=PROCESSED_ID_RETENTION_DAYS)).strftime("%Y-%m-%d")
    pruned_count = sum(1 for seen in processed_ids.values() if seen < cutoff)
    processed_ids = {k: v for k, v in processed_ids.items() if v >= cutoff}
    if pruned_count:
        print(f"Pruned {pruned_count} processed_ids entries older than {cutoff}")

    save_json(PROCESSED_IDS_FILE, processed_ids)
    save_json(EMAIL_CACHE_FILE, email_cache)
    save_json(DAILY_AGGREGATE_COUNTS_FILE, daily_aggregate_counts)

    print(
        f"Sync complete. Individual events processed: {individual_processed_count}, "
        f"aggregate users updated: {len(aggregates)}, "
        f"aggregate timeline entries sent: {aggregate_timeline_sent}"
    )


if __name__ == "__main__":
    backfill_days = int(os.environ.get("BACKFILL_DAYS", "0"))
    if backfill_days > 0:
        # One-time historical seed only - deliberately does not fall through
        # to main(), so a backfill run touches nothing else (no individual
        # events, no HubSpot calls). Trigger a normal run separately
        # afterward if you want today's data synced too.
        backfill_daily_aggregate_counts(datetime.now(timezone.utc), backfill_days)
    else:
        main()
