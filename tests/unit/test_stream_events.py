"""Unit tests for the B1 event schema. They use small synthetic trips only."""
import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from stream.events import (  # noqa: E402
    TRIP_END, TRIP_START, event_epoch_ms, make_event, sort_key,
)

TRIP = {
    "ride_id": "R1",
    "rideable_type": "electric_bike",
    "member_casual": "member",
    "started_at": "2025-07-14T08:00:00.000-04:00",
    "ended_at": "2025-07-14T08:12:30.000-04:00",
    "start_station_id": "6140.05",
    "end_station_id": "6266.06",
}


class EventSchemaTest(unittest.TestCase):
    def test_start_event_uses_start_station_and_start_time(self):
        ev = make_event(TRIP, TRIP_START)
        self.assertEqual(ev.event_type, TRIP_START)
        self.assertEqual(ev.station_id, "6140.05")
        self.assertEqual(ev.event_time, TRIP["started_at"])

    def test_end_event_uses_end_station_and_end_time(self):
        ev = make_event(TRIP, TRIP_END)
        self.assertEqual(ev.event_type, TRIP_END)
        self.assertEqual(ev.station_id, "6266.06")
        self.assertEqual(ev.event_time, TRIP["ended_at"])

    def test_json_has_exactly_the_agreed_fields(self):
        payload = json.loads(make_event(TRIP, TRIP_START).to_json())
        self.assertEqual(
            set(payload),
            {"ride_id", "event_type", "station_id", "event_time", "rideable_type", "member_casual"},
        )
        self.assertEqual(payload["ride_id"], "R1")
        self.assertEqual(payload["rideable_type"], "electric_bike")
        self.assertEqual(payload["member_casual"], "member")

    def test_kafka_key_is_station_id_bytes(self):
        self.assertEqual(make_event(TRIP, TRIP_END).kafka_key(), b"6266.06")

    def test_missing_station_raises(self):
        bad = dict(TRIP, start_station_id="  ")
        with self.assertRaises(ValueError):
            make_event(bad, TRIP_START)

    def test_unknown_event_type_raises(self):
        with self.assertRaises(ValueError):
            make_event(TRIP, "TRIP_MIDDLE")

    def test_epoch_ms_is_utc_based(self):
        # 08:00 New York (EDT, -04:00) is 12:00 UTC
        expected = int(datetime(2025, 7, 14, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertEqual(event_epoch_ms(TRIP["started_at"]), expected)

    def test_timestamp_without_offset_is_rejected(self):
        with self.assertRaises(ValueError):
            event_epoch_ms("2025-07-14T08:00:00")

    def test_sort_key_puts_start_before_end_at_same_time(self):
        trip = dict(TRIP, ended_at=TRIP["started_at"])  # same instant, for the ordering rule only
        start_key = sort_key(make_event(trip, TRIP_START))
        end_key = sort_key(make_event(trip, TRIP_END))
        self.assertLess(start_key, end_key)


if __name__ == "__main__":
    unittest.main()
