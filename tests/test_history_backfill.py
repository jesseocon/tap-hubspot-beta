"""History backfills: with history_backfill on, a history stream whose chosen properties were never
read for every record gets the history of every live id (the parent pages ids only, as key scans
do), once; it resumes from the parent's state and starts again when the properties change.
HubSpot returns the latest 20 versions of a property; a property at that cap is logged as
HISTORY_CAPPED (FourthRev deal 61763485871, 2026-12-17). Offline (tests/fake_hubspot.py)."""

import json
import logging

import pytest

from fake_hubspot import FakeHubSpot, last_state, run_tap

SIZES = {"contacts": 5, "companies": 3, "deals": 230}
SINCE = "2025-06-01T00:00:00+00:00"
STREAMS = ["deals", "deals_history_properties"]
FIELDS = {"deals_history_properties": ["id", "dealstage", "pipeline"]}


def bookmark(**extra):
    return {"bookmarks": {"deals": {"replication_key": "updatedAt", "replication_key_value": SINCE, **extra}}}


def history_ids(fake):
    return [i["id"] for batch in fake.history_inputs for i in batch]


def mark(messages):
    return (last_state(messages)["bookmarks"]["deals"].get("history_backfill") or {}).get("deals_history_properties")


def full_rows(messages):
    return [m["record"] for m in messages if m.get("type") == "RECORD" and m["stream"] == "deals"]


def history_rows(messages):
    return [m["record"] for m in messages if m.get("type") == "RECORD" and m["stream"] == "deals_history_properties"]


class Logged(logging.Handler):
    """The tap's log lines (its logger's handlers write to whichever stderr an earlier test had)."""

    def __init__(self):
        super().__init__()
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


@pytest.fixture
def capfd():
    handler = Logged()
    logger = logging.getLogger("tap-hubspot")
    logger.addHandler(handler)
    level = logger.level
    logger.setLevel(logging.INFO)
    yield handler
    logger.removeHandler(handler)
    logger.setLevel(level)


def lines(logged, marker):
    """The tap's `marker {json}` log lines so far (and forget them)."""
    found = [json.loads(m.split(marker + " ", 1)[1]) for m in logged.messages if marker + " " in m]
    logged.messages.clear()
    return found


def test_a_new_history_stream_gets_every_record_once(tmp_path, capfd):
    fake = FakeHubSpot(SIZES)
    messages = run_tap(fake, tmp_path, streams=STREAMS, fields=FIELDS, state=bookmark(), history_backfill=True)
    ids = history_ids(fake)
    every = sorted(r["id"] for r in fake.records["deals"])
    assert sorted(ids) == every  # each id once: the changed ones by the sync, the rest by the backfill
    assert all(len(batch) <= 50 for batch in fake.history_inputs)
    assert sorted(r["id"] for r in history_rows(messages)) == every
    done = mark(messages)
    assert done["completed_at"] and "after" not in done
    assert done["properties"] == sorted(done["properties"]) and "dealstage" in done["properties"]
    # Asked for the chosen properties only, and the listing for ids only.
    assert all(c["body"]["propertiesWithHistory"] for c in fake.calls if c["path"].endswith("batch/read"))
    assert not any("amount" in c["body"]["propertiesWithHistory"] for c in fake.calls if c["path"].endswith("batch/read"))
    listing = [c for c in fake.calls if c["method"] == "GET" and c["path"] == "crm/v3/objects/deals"
               and c["query"].get("properties") == "hs_object_id"]
    assert len(listing) == 3
    logged = lines(capfd, "HISTORY_BACKFILL")
    assert [line["event"] for line in logged][0] == "start" and logged[-1]["event"] == "done"
    assert logged[-1]["total"] == len(every) and logged[-1]["done"] == len(every) - len(full_rows(messages))


def test_done_once_then_again_when_the_properties_change(tmp_path):
    fake = FakeHubSpot(SIZES)
    first = run_tap(fake, tmp_path, streams=STREAMS, fields=FIELDS, state=bookmark(), history_backfill=True)
    state = last_state(first)
    fake.history_inputs.clear()
    run_tap(fake, tmp_path, streams=STREAMS, fields=FIELDS, state=state, history_backfill=True)
    assert len(history_ids(fake)) < len(fake.records["deals"])  # the changed records only
    fake.history_inputs.clear()
    changed = {"deals_history_properties": ["id", "dealstage", "amount"]}
    run_tap(fake, tmp_path, streams=STREAMS, fields=changed, state=state, history_backfill=True)
    assert sorted(history_ids(fake)) == sorted(r["id"] for r in fake.records["deals"])


def test_a_run_cut_short_resumes_after_its_last_saved_page(tmp_path):
    fake = FakeHubSpot(SIZES)
    first = run_tap(fake, tmp_path, streams=STREAMS, fields=FIELDS, state=bookmark(), history_backfill=True)
    props = mark(first)["properties"]
    every = sorted((r["id"] for r in fake.records["deals"]), key=int)
    cursor = every[149]
    fake.history_inputs.clear()
    resumed = bookmark(history_backfill={"deals_history_properties": {"properties": props, "after": cursor, "done": 150}})
    messages = run_tap(fake, tmp_path, streams=STREAMS, fields=FIELDS, state=resumed, history_backfill=True)
    listing = [c for c in fake.calls if c["method"] == "GET" and c["path"] == "crm/v3/objects/deals"
               and c["query"].get("properties") == "hs_object_id"]
    assert listing[0]["query"]["after"] == cursor
    after = {i for i in every if int(i) > int(cursor)}
    assert after <= set(history_ids(fake))
    assert mark(messages)["completed_at"]


def test_a_sync_with_no_bookmark_lists_only_for_the_records_outside_its_window(tmp_path):
    """A first sync reads the records from start_date; the listing hands over the rest."""
    fake = FakeHubSpot(SIZES)
    messages = run_tap(fake, tmp_path, streams=STREAMS, fields=FIELDS, history_backfill=True)
    ids = history_ids(fake)
    assert sorted(ids) == sorted(r["id"] for r in fake.records["deals"])
    assert len(ids) == len(set(ids))
    assert mark(messages)["completed_at"]


def test_off_without_the_setting(tmp_path):
    fake = FakeHubSpot(SIZES)
    messages = run_tap(fake, tmp_path, streams=STREAMS, fields=FIELDS, state=bookmark())
    assert len(history_ids(fake)) < len(fake.records["deals"])
    assert mark(messages) is None


def test_properties_at_hubspots_cap_are_logged(tmp_path, capfd):
    fake = FakeHubSpot(SIZES)
    fake.history_versions = 20
    run_tap(fake, tmp_path, streams=STREAMS, fields=FIELDS, history_backfill=True)
    capped = {line["property"]: line for line in lines(capfd, "HISTORY_CAPPED")}
    assert capped["dealstage"]["records"] == sum(1 for r in fake.records["deals"] if r["properties"].get("dealstage"))
    assert capped["dealstage"]["cap"] == 20
    fake.history_versions = 3
    run_tap(fake, tmp_path, streams=STREAMS, fields=FIELDS, history_backfill=True)
    assert lines(capfd, "HISTORY_CAPPED") == []
