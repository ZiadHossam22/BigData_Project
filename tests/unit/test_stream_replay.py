"""Unit tests for the B1 replay engine: ordering, pacing, invalid rows, stop, and sending.

All data here is synthetic. A fake clock and a fake sink replace real time and Kafka.
"""
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from stream.events import TRIP_END, TRIP_START  # noqa: E402
from stream.replay import Pacer, ReplayStats, merged_events, read_trip_rows, replay  # noqa: E402


def trip(ride_id, start, end, start_station="S1", end_station="S2"):
    return {
        "ride_id": ride_id,
        "rideable_type": "classic_bike",
        "member_casual": "casual",
        "started_at": start,
        "ended_at": end,
        "start_station_id": start_station,
        "end_station_id": end_station,
    }


class FakeClock:
    """Time only moves when the code sleeps."""

    def __init__(self):
        self.now = 0.0
        self.slept = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds
        self.slept += seconds


class FakeSink:
    def __init__(self):
        self.sent = []

    def send(self, key, value):
        self.sent.append((key, value))


class MergeTest(unittest.TestCase):
    def test_merge_orders_starts_and_ends_by_time(self):
        starts = [trip("A", "2025-07-14T08:00:00.000-04:00", "2025-07-14T08:12:30.000-04:00"),
                  trip("B", "2025-07-14T08:05:00.000-04:00", "2025-07-14T08:20:00.000-04:00")]
        ends = sorted(starts, key=lambda r: r["ended_at"])
        stats = ReplayStats()
        order = [(e.event_type, e.ride_id) for _, e in merged_events(starts, ends, stats)]
        self.assertEqual(order, [(TRIP_START, "A"), (TRIP_START, "B"),
                                 (TRIP_END, "A"), (TRIP_END, "B")])
        self.assertEqual(stats.invalid_rows, 0)

    def test_same_timestamp_start_comes_before_end(self):
        t = "2025-07-14T09:00:00.000-04:00"
        same = [trip("C", t, t)]
        stats = ReplayStats()
        order = [e.event_type for _, e in merged_events(same, same, stats)]
        self.assertEqual(order, [TRIP_START, TRIP_END])

    def test_invalid_rows_are_counted_and_skipped(self):
        good = trip("G", "2025-07-14T10:00:00.000-04:00", "2025-07-14T10:05:00.000-04:00")
        bad = dict(good, ride_id="X", start_station_id="")
        stats = ReplayStats()
        events = list(merged_events([bad, good], [good], stats))
        self.assertEqual(stats.invalid_rows, 1)
        # good trip: start at 10:00, end at 10:05 -> START must come first
        self.assertEqual([e.event_type for _, e in events], [TRIP_START, TRIP_END])

    def test_trip_with_bad_end_drops_both_events_and_counts_once(self):
        # Start is fine, end time is garbage. The same row is in both files,
        # as it is in the real exports. Neither event may be sent.
        bad = trip("P1", "2025-07-14T08:00:00.000-04:00", "garbage")
        stats = ReplayStats()
        events = list(merged_events([bad], [bad], stats))
        self.assertEqual(events, [])
        self.assertEqual(stats.invalid_rows, 1)

    def test_reads_csv_rows_lazily_from_file(self):
        header = "ride_id,rideable_type,member_casual,started_at,ended_at,start_station_id,end_station_id\n"
        body = "F1,electric_bike,member,2025-07-14T07:00:00.000-04:00,2025-07-14T07:10:00.000-04:00,S1,S2\n"
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "part-00000.csv"
            path.write_text(header + body, encoding="utf-8")
            rows = list(read_trip_rows(path))
        self.assertEqual(rows[0]["ride_id"], "F1")
        self.assertEqual(rows[0]["start_station_id"], "S1")


class PacingTest(unittest.TestCase):
    def test_speedup_60_turns_one_minute_into_one_second(self):
        clock = FakeClock()
        pacer = Pacer(speedup=60, clock=clock, sleep=clock.sleep)
        pacer.wait_for(0)                 # origin: no wait
        pacer.wait_for(60_000)            # 60 s of source time
        self.assertAlmostEqual(clock.slept, 1.0)

    def test_speedup_1_is_real_time(self):
        clock = FakeClock()
        pacer = Pacer(speedup=1, clock=clock, sleep=clock.sleep)
        pacer.wait_for(0)
        pacer.wait_for(60_000)
        self.assertAlmostEqual(clock.slept, 60.0)

    def test_infinite_speedup_never_waits(self):
        clock = FakeClock()
        pacer = Pacer(speedup=float("inf"), clock=clock, sleep=clock.sleep)
        pacer.wait_for(0)
        pacer.wait_for(10 ** 9)
        self.assertEqual(clock.slept, 0.0)

    def test_speedup_must_be_positive(self):
        with self.assertRaises(ValueError):
            Pacer(speedup=0)


class ReplayTest(unittest.TestCase):
    def test_sends_every_event_with_station_key_and_json(self):
        starts = [trip("A", "2025-07-14T08:00:00.000-04:00", "2025-07-14T08:12:30.000-04:00",
                       start_station="6140.05", end_station="6266.06")]
        ends = starts
        sink = FakeSink()
        stats = ReplayStats()
        pacer = Pacer(speedup=float("inf"))
        replay(merged_events(starts, ends, stats), sink, pacer, stats)

        self.assertEqual(stats.published, 2)
        self.assertEqual(len(sink.sent), 2)
        first_key, first_value = sink.sent[0]
        self.assertEqual(first_key, b"6140.05")           # TRIP_START -> start station
        self.assertEqual(json.loads(first_value)["event_type"], TRIP_START)
        second_key, second_value = sink.sent[1]
        self.assertEqual(second_key, b"6266.06")          # TRIP_END -> end station
        self.assertEqual(json.loads(second_value)["event_type"], TRIP_END)

    def test_stop_request_ends_replay_early(self):
        starts = [trip(f"T{i}", f"2025-07-14T08:{i:02d}:00.000-04:00",
                       f"2025-07-14T09:{i:02d}:00.000-04:00") for i in range(5)]
        sink = FakeSink()
        stats = ReplayStats()
        replay(merged_events(starts, [], stats), sink, Pacer(speedup=float("inf")), stats,
               should_stop=lambda: len(sink.sent) >= 2)
        self.assertEqual(stats.published, 2)


if __name__ == "__main__":
    unittest.main()
