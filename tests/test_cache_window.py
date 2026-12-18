"""Unit tests for the two-segment event cache window.

Loads ``event_utils`` straight from its file (no Home Assistant needed).
The frontend's month view requests the visible grid, which starts before
today, so these tests check that the cached window always contains it.
"""
import importlib.util
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

_MOD_PATH = (
    Path(__file__).resolve().parents[1]
    / "custom_components"
    / "exchange_calendar"
    / "event_utils.py"
)
_spec = importlib.util.spec_from_file_location("event_utils", _MOD_PATH)
eu = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(eu)

TZ = ZoneInfo("Europe/Budapest")
MONDAY, SUNDAY = 0, 6


def sod(d: date) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=TZ)


def every_day(start=date(2026, 1, 1), end=date(2027, 12, 31)):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def month_grid(today: date, week_start: int, fixed_six_weeks: bool):
    """Return the (start, end) dates of the month grid the frontend shows."""
    first = today.replace(day=1)
    lead = (first.weekday() - week_start) % 7
    grid_start = first - timedelta(days=lead)
    if fixed_six_weeks:
        return grid_start, grid_start + timedelta(days=42)
    next_first = (first.replace(day=28) + timedelta(days=4)).replace(day=1)
    days_in_month = (next_first - first).days
    weeks = -(-(lead + days_in_month) // 7)
    return grid_start, grid_start + timedelta(days=7 * weeks)


def covers(today: date, start: datetime, end: datetime, days_ahead=30, **flags):
    past_start, split, forward_end = eu.cache_window(today, days_ahead)
    flags.setdefault("past_ok", True)
    flags.setdefault("forward_ok", True)
    return eu.cache_covers(
        start,
        end,
        past_start=sod(past_start),
        split=sod(split),
        forward_end=sod(forward_end),
        **flags,
    )


# ── cache_window ──────────────────────────────────────────────────────────


def test_window_shape():
    past_start, split, forward_end = eu.cache_window(date(2026, 12, 18), 30)
    assert past_start == date(2026, 11, 24)  # the 1st minus 7 days
    assert split == date(2026, 12, 18)
    assert forward_end == date(2027, 1, 17)  # today + 30 > the 1st + 43


def test_window_reaches_the_month_grid_end_early_in_the_month():
    _, _, forward_end = eu.cache_window(date(2026, 12, 1), 30)
    assert forward_end == date(2027, 1, 13)  # the 1st + 43, not today + 30


@pytest.mark.parametrize("week_start", [MONDAY, SUNDAY])
@pytest.mark.parametrize("fixed_six_weeks", [True, False])
def test_month_grid_is_covered_on_every_day(week_start, fixed_six_weeks):
    for today in every_day():
        grid_start, grid_end = month_grid(today, week_start, fixed_six_weeks)
        assert covers(today, sod(grid_start), sod(grid_end)), today


@pytest.mark.parametrize("shift_hours", [-12, 12])
def test_month_grid_is_covered_with_a_different_browser_timezone(shift_hours):
    shift = timedelta(hours=shift_hours)
    for today in every_day():
        for week_start in (MONDAY, SUNDAY):
            grid_start, grid_end = month_grid(today, week_start, True)
            assert covers(
                today, sod(grid_start) + shift, sod(grid_end) + shift
            ), (today, week_start)


def test_week_and_day_views_are_covered_on_every_day():
    for today in every_day():
        assert covers(today, sod(today), sod(today + timedelta(days=1)))
        assert covers(today, sod(today), sod(today + timedelta(days=7)))
        for week_start in (MONDAY, SUNDAY):
            start = today - timedelta(days=(today.weekday() - week_start) % 7)
            assert covers(today, sod(start), sod(start + timedelta(days=7)))


# ── cache_covers ──────────────────────────────────────────────────────────

TODAY = date(2026, 12, 18)


def test_forward_only_range_ignores_the_past_segment():
    start, end = sod(TODAY), sod(TODAY + timedelta(days=3))
    assert covers(TODAY, start, end, past_ok=False)
    assert not covers(TODAY, start, end, forward_ok=False)


def test_past_only_range_ignores_the_forward_segment():
    start, end = sod(date(2026, 12, 5)), sod(date(2026, 12, 10))
    assert covers(TODAY, start, end, forward_ok=False)
    assert not covers(TODAY, start, end, past_ok=False)


def test_range_spanning_both_segments_needs_both():
    start, end = sod(date(2026, 12, 14)), sod(date(2026, 12, 21))
    assert covers(TODAY, start, end)
    assert not covers(TODAY, start, end, past_ok=False)
    assert not covers(TODAY, start, end, forward_ok=False)


def test_range_ending_exactly_at_the_split_is_past_only():
    assert covers(TODAY, sod(date(2026, 12, 17)), sod(TODAY), forward_ok=False)


def test_range_before_the_window_is_never_covered():
    # The previous month: must go live, the cache holds nothing that old.
    assert not covers(TODAY, sod(date(2026, 10, 26)), sod(date(2026, 12, 7)))
    # One day too early is enough.
    assert not covers(TODAY, sod(date(2026, 11, 23)), sod(date(2026, 12, 1)))


def test_range_beyond_the_window_is_not_covered():
    assert not covers(TODAY, sod(TODAY), sod(date(2027, 1, 18)))
    assert covers(TODAY, sod(TODAY), sod(date(2027, 1, 17)))


def test_missing_window_is_not_covered():
    assert not eu.cache_covers(
        sod(TODAY),
        sod(TODAY + timedelta(days=1)),
        past_start=None,
        split=None,
        forward_end=None,
        past_ok=True,
        forward_ok=True,
    )


def test_past_part_without_a_past_start_is_not_covered():
    assert not eu.cache_covers(
        sod(date(2026, 12, 10)),
        sod(date(2026, 12, 20)),
        past_start=None,
        split=sod(TODAY),
        forward_end=sod(date(2027, 1, 17)),
        past_ok=True,
        forward_ok=True,
    )


# ── merge_event_lists ─────────────────────────────────────────────────────


def ev(uid, start, end=None):
    return {"uid": uid, "start": start, "end": end or start, "summary": uid}


def test_merge_sorts_by_start_and_mixes_dates_with_datetimes():
    past = [ev("a", datetime(2026, 12, 10, 9, tzinfo=TZ)), ev("b", date(2026, 12, 15))]
    forward = [ev("d", date(2026, 12, 20)), ev("c", datetime(2026, 12, 18, 8, tzinfo=TZ))]
    merged = eu.merge_event_lists(past, forward, TZ)
    assert [e["uid"] for e in merged] == ["a", "b", "c", "d"]


def test_merge_keeps_a_boundary_spanning_event_once():
    spanning = ev("trip", date(2026, 12, 17), date(2026, 12, 20))
    merged = eu.merge_event_lists([spanning], [dict(spanning)], TZ)
    assert len(merged) == 1


def test_merge_keeps_occurrences_of_a_recurring_event():
    past = [ev("series", datetime(2026, 12, 11, 10, tzinfo=TZ))]
    forward = [ev("series", datetime(2026, 12, 18, 10, tzinfo=TZ))]
    assert len(eu.merge_event_lists(past, forward, TZ)) == 2


def test_merge_does_not_deduplicate_events_without_a_uid():
    start = datetime(2026, 12, 18, 10, tzinfo=TZ)
    assert len(eu.merge_event_lists([ev(None, start)], [ev(None, start)], TZ)) == 2


def test_merge_does_not_modify_its_inputs():
    past, forward = [ev("b", date(2026, 12, 15))], [ev("a", date(2026, 12, 18))]
    eu.merge_event_lists(past, forward, TZ)
    assert [e["uid"] for e in past] == ["b"] and [e["uid"] for e in forward] == ["a"]
