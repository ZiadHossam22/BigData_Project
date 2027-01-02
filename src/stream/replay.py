"""Replay engine for task B1. It has no Kafka import, so it can be unit-tested with a fake sink.

1. merged_events(): merges two time-sorted inputs, the trip starts and the trip ends,
   into one stream in event-time order. It keeps only one row of each input in memory.
2. Pacer: waits so that source time runs `speedup` times faster than real time.
3. replay(): sends every event to a sink (Kafka in kafka_producer.py, a fake in tests).
"""
from __future__ import annotations

import csv
import heapq
import logging
import time
from dataclasses import dataclass, field
from operator import itemgetter
from pathlib import Path
from typing import Callable, Iterable, Iterator, Mapping, Protocol

from stream.events import TRIP_END, TRIP_START, BikeEvent, make_event, sort_key

log = logging.getLogger("replay")
MAX_LOGGED_INVALID = 20


class Sink(Protocol):
    def send(self, key: bytes, value: str) -> None: ...


@dataclass
class ReplayStats:
    published: int = 0
    invalid_rows: int = 0
    first_event_ms: int | None = None
    last_event_ms: int | None = None


def read_trip_rows(path: Path) -> Iterator[dict[str, str]]:
    """Read a CSV one row at a time (the whole file is never loaded)."""
    with path.open(newline="", encoding="utf-8") as fh:
        yield from csv.DictReader(fh)


def check_trip(row: Mapping[str, str]) -> None:
    """Validate a whole trip row: both of its events must be buildable.

    A trip is kept or dropped as one unit. If the start is fine but the end is not,
    the trip is dropped, so Flink never receives a start without its end.
    Raises ValueError with the reason.
    """
    for event_type in (TRIP_START, TRIP_END):
        sort_key(make_event(row, event_type))


def _events_for(rows: Iterable[Mapping[str, str]], event_type: str,
                stats: ReplayStats, count_invalid: bool
                ) -> Iterator[tuple[tuple[int, int, str], BikeEvent]]:
    for row in rows:
        try:
            check_trip(row)  # the rule is per trip, so both files reach the same decision
            event = make_event(row, event_type)
            key = sort_key(event)
        except ValueError as exc:
            # Only the starts file counts invalid trips, so each trip is counted once.
            if count_invalid:
                stats.invalid_rows += 1
                if stats.invalid_rows <= MAX_LOGGED_INVALID:
                    log.warning("skipping invalid trip: %s", exc)
            continue
        yield key, event


def merged_events(starts: Iterable[Mapping[str, str]],
                  ends: Iterable[Mapping[str, str]],
                  stats: ReplayStats) -> Iterator[tuple[int, BikeEvent]]:
    """Yield (event_epoch_ms, event) for all events, in event-time order.

    Both inputs come from the same trips, so a trip is either kept in both or
    dropped from both. Each input must be sorted by its own time column; heapq.merge
    then produces one ordered stream without sorting everything in memory.
    """
    starts_it = _events_for(starts, TRIP_START, stats, count_invalid=True)
    ends_it = _events_for(ends, TRIP_END, stats, count_invalid=False)
    for key, event in heapq.merge(starts_it, ends_it, key=itemgetter(0)):
        yield key[0], event


@dataclass
class Pacer:
    """Maps event time to wall-clock time. speedup=60 means 1 source hour per real minute.

    Use float("inf") to disable pacing (dry runs and tests).
    """

    speedup: float
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    _origin_ms: int | None = field(default=None, init=False)
    _origin_wall: float = field(default=0.0, init=False)

    def __post_init__(self) -> None:
        if not self.speedup > 0:
            raise ValueError("speedup must be greater than 0")

    def wait_for(self, event_ms: int, should_stop: Callable[[], bool] = lambda: False) -> None:
        if self._origin_ms is None:
            # The first event is the origin: it is sent now.
            self._origin_ms = event_ms
            self._origin_wall = self.clock()
            return
        source_seconds = (event_ms - self._origin_ms) / 1000.0
        target = self._origin_wall + source_seconds / self.speedup
        # Sleep in small steps so that a stop request is noticed quickly.
        while not should_stop():
            delay = target - self.clock()
            if delay <= 0:
                return
            self.sleep(min(delay, 1.0))


def replay(events: Iterable[tuple[int, BikeEvent]], sink: Sink, pacer: Pacer,
           stats: ReplayStats, should_stop: Callable[[], bool] = lambda: False,
           progress_every: int = 100_000) -> ReplayStats:
    """Send every event in order, paced by `pacer`, until the input ends or a stop is requested."""
    for event_ms, event in events:
        if should_stop():
            log.warning("stop requested after %d events", stats.published)
            break
        pacer.wait_for(event_ms, should_stop)
        if should_stop():
            break
        sink.send(event.kafka_key(), event.to_json())
        stats.published += 1
        if stats.first_event_ms is None:
            stats.first_event_ms = event_ms
        stats.last_event_ms = event_ms
        if stats.published % progress_every == 0:
            log.info("published %d events", stats.published)
    return stats
