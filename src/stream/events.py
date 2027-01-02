"""Event schema for the replay stream (task B1).

Every cleaned trip becomes two JSON events:

    TRIP_START  station_id = start_station_id, event_time = started_at
    TRIP_END    station_id = end_station_id,   event_time = ended_at

Both events carry the same ride_id, so Flink can pair them in task B4.
The Kafka message key is station_id, as the assignment requires.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Mapping

TOPIC = "bike_events"
TRIP_START = "TRIP_START"
TRIP_END = "TRIP_END"

# Used to order events that have the same timestamp: a start comes before an end.
_TYPE_RANK = {TRIP_START: 0, TRIP_END: 1}

# Columns a trip must have before it can become events.
REQUIRED_FIELDS = (
    "ride_id", "rideable_type", "member_casual",
    "started_at", "ended_at", "start_station_id", "end_station_id",
)


@dataclass(frozen=True)
class BikeEvent:
    """One event. The field names are the JSON field names."""

    ride_id: str
    event_type: str
    station_id: str
    event_time: str        # ISO 8601 with the New York offset, e.g. 2025-07-14T08:00:00.000-04:00
    rideable_type: str
    member_casual: str

    def to_json(self) -> str:
        # Compact JSON, fields in the same order every time.
        return json.dumps(asdict(self), separators=(",", ":"))

    def kafka_key(self) -> bytes:
        # station_id is the Kafka message key, so all events of one station
        # go to the same partition.
        return self.station_id.encode("utf-8")


def event_epoch_ms(event_time: str) -> int:
    """Return the epoch in milliseconds for an ISO timestamp that has an offset.

    Raises ValueError for a malformed value or a value without a time zone.
    """
    try:
        parsed = datetime.fromisoformat(event_time)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"bad timestamp {event_time!r}") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp has no offset: {event_time!r}")
    return int(round(parsed.timestamp() * 1000))


def make_event(trip: Mapping[str, str], event_type: str) -> BikeEvent:
    """Build the TRIP_START or TRIP_END event of one trip row.

    Raises ValueError if the event type is unknown or a required field is empty.
    """
    if event_type not in _TYPE_RANK:
        raise ValueError(f"unknown event type {event_type!r}")
    missing = [f for f in REQUIRED_FIELDS if not (trip.get(f) or "").strip()]
    if missing:
        raise ValueError(f"trip {trip.get('ride_id')!r} is missing {missing}")

    is_start = event_type == TRIP_START
    return BikeEvent(
        ride_id=trip["ride_id"],
        event_type=event_type,
        station_id=trip["start_station_id" if is_start else "end_station_id"],
        event_time=trip["started_at" if is_start else "ended_at"],
        rideable_type=trip["rideable_type"],
        member_casual=trip["member_casual"],
    )


def sort_key(event: BikeEvent) -> tuple[int, int, str]:
    """Order events by time, then START before END, then ride_id (fully deterministic)."""
    return (event_epoch_ms(event.event_time), _TYPE_RANK[event.event_type], event.ride_id)
