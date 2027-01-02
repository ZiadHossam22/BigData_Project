#!/usr/bin/env python3
"""Task B1: Kafka replay producer.

Reads the replay week written by export_replay_week.py and publishes every trip as two
JSON events to the topic bike_events:

    TRIP_START  key = start_station_id, event_time = started_at
    TRIP_END    key = end_station_id,   event_time = ended_at

Events are sent in event-time order. --speedup 60 replays one hour of source time
per real minute. --dry-run reads and orders the events and counts them, without Kafka.

Partitions: the default is 1 partition. That keeps one global order, which Flink
needs for event-time windows. With more partitions, events are ordered only inside
each partition (one station's events), so the order across stations is not kept.

Stop: Ctrl+C or SIGTERM stops after the current event. Everything sent so far is
flushed to Kafka before the program exits.
"""
from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Makes the "stream" package importable when this file is run as a script.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stream.events import TOPIC  # noqa: E402
from stream.replay import Pacer, ReplayStats, merged_events, read_trip_rows, replay  # noqa: E402

log = logging.getLogger("kafka_producer")

CONNECT_ATTEMPTS = 5
SEND_ATTEMPTS = 5


class CountingSink:
    """Dry-run sink: counts events and sends nothing."""

    def __init__(self) -> None:
        self.sent = 0
        self.failed = 0

    def send(self, key: bytes, value: str) -> None:
        self.sent += 1

    def close(self) -> None:
        pass


class KafkaSink:
    """Publishes events to one topic. Connection and send errors are retried."""

    def __init__(self, bootstrap_servers: str, topic: str, partitions: int,
                 backoff_s: float = 2.0) -> None:
        # Imported here, so the dry run and the unit tests do not need kafka-python.
        from kafka import KafkaProducer
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import KafkaError, NoBrokersAvailable, TopicAlreadyExistsError

        self._kafka_error = KafkaError
        self._backoff_s = backoff_s
        self.topic = topic
        self.failed = 0  # events whose delivery Kafka reported as failed

        last_error: Exception | None = None
        for attempt in range(1, CONNECT_ATTEMPTS + 1):
            try:
                # Create the topic if it is missing (same as the documented command).
                admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
                try:
                    admin.create_topics(
                        [NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
                    log.info("created topic %s with %d partition(s)", topic, partitions)
                except TopicAlreadyExistsError:
                    log.info("topic %s already exists, reusing it", topic)
                finally:
                    admin.close()
                # acks="all": the broker confirms only after the data is stored.
                self._producer: Any = KafkaProducer(
                    bootstrap_servers=bootstrap_servers, acks="all", linger_ms=5, retries=5)
                break
            except NoBrokersAvailable as exc:
                last_error = exc
                log.warning("Kafka not reachable at %s (attempt %d/%d)",
                            bootstrap_servers, attempt, CONNECT_ATTEMPTS)
                time.sleep(backoff_s * attempt)
        else:
            raise RuntimeError(f"cannot connect to Kafka at {bootstrap_servers}") from last_error

    def send(self, key: bytes, value: str) -> None:
        for attempt in range(1, SEND_ATTEMPTS + 1):
            try:
                future = self._producer.send(self.topic, key=key, value=value.encode("utf-8"))
                # Delivery is asynchronous: a failure shows up here, not in send().
                future.add_errback(self._on_delivery_error)
                return
            except self._kafka_error as exc:  # for example the buffer is full or the broker is down
                log.warning("send failed (attempt %d/%d): %s", attempt, SEND_ATTEMPTS, exc)
                time.sleep(self._backoff_s * attempt)
        raise RuntimeError("Kafka send failed after all retries")

    def _on_delivery_error(self, exc: Exception) -> None:
        self.failed += 1
        if self.failed <= 20:
            log.error("delivery failed: %s", exc)

    def close(self) -> None:
        self._producer.flush(timeout=60)
        self._producer.close(timeout=30)
        if self.failed:
            log.error("%d events were not delivered", self.failed)


def single_csv(folder: Path) -> Path:
    """Return the one part-*.csv file that Spark wrote into a folder."""
    parts = sorted(folder.glob("part-*.csv"))
    if len(parts) != 1:
        raise ValueError(f"expected exactly one part-*.csv in {folder}, found {len(parts)}")
    return parts[0]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Task B1: replay trips as TRIP_START / TRIP_END events to Kafka")
    parser.add_argument("--starts-dir", required=True, type=Path,
                        help="folder written by export_replay_week.py (starts/)")
    parser.add_argument("--ends-dir", required=True, type=Path,
                        help="folder written by export_replay_week.py (ends/)")
    parser.add_argument("--bootstrap-servers",
                        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_BIKE_EVENTS", TOPIC))
    parser.add_argument("--partitions", type=int, default=1,
                        help="1 keeps one global event order (see the module docstring)")
    parser.add_argument("--speedup", type=float,
                        default=float(os.getenv("REPLAY_SPEEDUP", "60")),
                        help="60 = one hour of source time per real minute")
    parser.add_argument("--dry-run", action="store_true",
                        help="read and order the events and count them; no Kafka, no waiting")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    try:
        starts_file = single_csv(args.starts_dir)
        ends_file = single_csv(args.ends_dir)
        pacer = Pacer(speedup=float("inf") if args.dry_run else args.speedup)
    except (ValueError, OSError) as exc:
        log.error("%s", exc)
        return 1

    # Ctrl+C and SIGTERM only set a flag. The loop checks it between events,
    # so the program stops cleanly and does not lose the events already sent.
    stop_requested = False

    def request_stop(signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True
        log.warning("signal %d received: stopping after the current event", signum)

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    try:
        sink: Any = CountingSink() if args.dry_run else KafkaSink(
            args.bootstrap_servers, args.topic, args.partitions)
    except RuntimeError as exc:
        log.error("%s", exc)
        return 1

    stats = ReplayStats()
    events = merged_events(read_trip_rows(starts_file), read_trip_rows(ends_file), stats)
    log.info("replaying %s and %s (speedup=%s, dry_run=%s)",
             starts_file.name, ends_file.name, args.speedup, args.dry_run)

    started = time.monotonic()
    exit_code = 0
    try:
        replay(events, sink, pacer, stats, should_stop=lambda: stop_requested)
    except RuntimeError as exc:
        log.error("replay aborted: %s", exc)
        exit_code = 1
    finally:
        sink.close()

    elapsed = time.monotonic() - started
    log.info("published=%d invalid_rows=%d delivery_failures=%d elapsed=%.1fs",
             stats.published, stats.invalid_rows, sink.failed, elapsed)
    if stats.first_event_ms is not None and stats.last_event_ms is not None:
        first = datetime.fromtimestamp(stats.first_event_ms / 1000, tz=timezone.utc)
        last = datetime.fromtimestamp(stats.last_event_ms / 1000, tz=timezone.utc)
        log.info("event time window (UTC): %s .. %s", first.isoformat(), last.isoformat())

    if exit_code == 0 and (stop_requested or sink.failed):
        exit_code = 2  # stopped early or some deliveries failed
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
