"""
FastF1 Data Producer
Loads F1 session data (live or historical) and produces lap events to Kafka.

Modes:
  replay   - streams historical session data at configurable speed
  live     - polls FastF1 live timing during a race weekend
"""

import json
import logging
import os
import time
from datetime import datetime, timezone

import fastf1
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("f1_producer")

# ── Config ────────────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_LAP_EVENTS = os.getenv("KAFKA_TOPIC_LAP_EVENTS", "f1.lap_events")
FASTF1_CACHE_DIR = os.getenv("FASTF1_CACHE_DIR", "./f1_cache")
F1_SEASON = int(os.getenv("F1_SEASON", "2024"))
SESSION_MODE = os.getenv("F1_SESSION_MODE", "replay")  # 'replay' | 'live'

# Replay playback speed multiplier (e.g. 10 = 10x faster than real-time)
REPLAY_SPEED = float(os.getenv("REPLAY_SPEED", "10"))


# ── Kafka ─────────────────────────────────────────────────────────────────────

def make_producer(retries: int = 10, delay: int = 5) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=3,
                max_block_ms=30_000,
            )
            log.info("Connected to Kafka at %s", KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka not ready (attempt %d/%d) — retrying in %ds", attempt, retries, delay)
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after %d attempts" % retries)


def on_send_error(exc: Exception) -> None:
    log.error("Failed to send message to Kafka: %s", exc)


# ── FastF1 helpers ────────────────────────────────────────────────────────────

def setup_fastf1_cache() -> None:
    os.makedirs(FASTF1_CACHE_DIR, exist_ok=True)
    fastf1.Cache.enable_cache(FASTF1_CACHE_DIR)
    log.info("FastF1 cache enabled at %s", FASTF1_CACHE_DIR)


def build_lap_event(lap, session_key: str) -> dict:
    """Convert a FastF1 lap row into our standard lap event schema."""

    def safe_float(val, default=None):
        try:
            v = float(val)
            return None if (v != v) else round(v, 3)  # NaN check
        except (TypeError, ValueError):
            return default

    def safe_int(val, default=None):
        try:
            return int(val)
        except (TypeError, ValueError):
            return default

    # Lap time in seconds
    lap_time_s = None
    if hasattr(lap, "LapTime") and lap.LapTime is not None:
        try:
            lap_time_s = round(lap.LapTime.total_seconds(), 3)
        except AttributeError:
            pass

    sector_1 = sector_2 = sector_3 = None
    for attr, key in [("Sector1Time", "s1"), ("Sector2Time", "s2"), ("Sector3Time", "s3")]:
        if hasattr(lap, attr) and getattr(lap, attr) is not None:
            try:
                if key == "s1":
                    sector_1 = round(getattr(lap, attr).total_seconds(), 3)
                elif key == "s2":
                    sector_2 = round(getattr(lap, attr).total_seconds(), 3)
                else:
                    sector_3 = round(getattr(lap, attr).total_seconds(), 3)
            except AttributeError:
                pass

    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "session_key": session_key,
        "driver_number": str(getattr(lap, "DriverNumber", "")),
        "driver_code": str(getattr(lap, "Driver", "")),
        "team": str(getattr(lap, "Team", "")),
        "lap_number": safe_int(getattr(lap, "LapNumber", None)),
        "lap_time_seconds": lap_time_s,
        "sector_1": sector_1,
        "sector_2": sector_2,
        "sector_3": sector_3,
        "compound": str(getattr(lap, "Compound", "UNKNOWN")),
        "tyre_life": safe_int(getattr(lap, "TyreLife", None)),
        "position": safe_int(getattr(lap, "Position", None)),
        "gap_to_leader": safe_float(getattr(lap, "GapToLeader", None), default=0.0),
        "speed_trap": safe_float(getattr(lap, "SpeedST", None)),
        "is_pit_lap": bool(getattr(lap, "PitOutTime", None) or getattr(lap, "PitInTime", None)),
        "is_personal_best": bool(getattr(lap, "IsPersonalBest", False)),
        "track_status": str(getattr(lap, "TrackStatus", "1")),
    }


# ── Replay mode ───────────────────────────────────────────────────────────────

def run_replay(producer: KafkaProducer, event_name: str, session_type: str = "R") -> None:
    """
    Load a historical session and stream laps to Kafka in chronological order,
    throttled by REPLAY_SPEED relative to real race timing.
    """
    log.info("Loading session: %d %s %s", F1_SEASON, event_name, session_type)
    session = fastf1.get_session(F1_SEASON, event_name, session_type)
    session.load(laps=True, telemetry=False, weather=False, messages=False)

    session_key = f"{F1_SEASON}_{event_name.replace(' ', '')}_{session_type}"
    laps = session.laps.sort_values("LapStartTime")

    log.info("Loaded %d laps for %s — starting replay at %.0fx speed", len(laps), session_key, REPLAY_SPEED)

    prev_lap_start = None
    produced = 0

    for _, lap in laps.iterrows():
        # Throttle to simulate real-time pace
        if prev_lap_start is not None and hasattr(lap, "LapStartTime"):
            try:
                delta = (lap.LapStartTime - prev_lap_start).total_seconds()
                if delta > 0:
                    time.sleep(delta / REPLAY_SPEED)
            except (TypeError, AttributeError):
                pass

        prev_lap_start = getattr(lap, "LapStartTime", None)

        event = build_lap_event(lap, session_key)
        producer.send(
            TOPIC_LAP_EVENTS,
            key=event["driver_code"],
            value=event,
        ).add_errback(on_send_error)

        produced += 1
        if produced % 50 == 0:
            producer.flush()
            log.info("Produced %d lap events (driver=%s lap=%s)", produced, event["driver_code"], event["lap_number"])

    producer.flush()
    log.info("Replay complete — %d events produced to %s", produced, TOPIC_LAP_EVENTS)


# ── Live mode ─────────────────────────────────────────────────────────────────

def run_live(producer: KafkaProducer) -> None:
    """
    Poll FastF1 live timing every 10 seconds and produce new laps to Kafka.
    Intended for use during an active race weekend.
    """
    log.info("Starting live timing mode (polling every 10s)...")

    session = fastf1.get_session(F1_SEASON, "latest", "R")
    session_key = f"{F1_SEASON}_live_R"
    seen_laps: set = set()

    while True:
        try:
            session.load(laps=True, telemetry=False, weather=False, messages=False)
            for _, lap in session.laps.iterrows():
                lap_id = (str(getattr(lap, "DriverNumber", "")), safe_int(getattr(lap, "LapNumber", None)))
                if lap_id not in seen_laps:
                    seen_laps.add(lap_id)
                    event = build_lap_event(lap, session_key)
                    producer.send(TOPIC_LAP_EVENTS, key=event["driver_code"], value=event).add_errback(on_send_error)

            producer.flush()
            log.info("Live poll: %d total laps seen", len(seen_laps))
        except Exception as exc:
            log.error("Live timing error: %s", exc)

        time.sleep(10)


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    setup_fastf1_cache()
    producer = make_producer()

    try:
        if SESSION_MODE == "live":
            run_live(producer)
        else:
            # Default replay: 2024 Bahrain GP
            event_name = os.getenv("F1_EVENT", "Bahrain Grand Prix")
            session_type = os.getenv("F1_SESSION_TYPE", "R")
            run_replay(producer, event_name, session_type)
    except KeyboardInterrupt:
        log.info("Producer stopped by user.")
    finally:
        producer.close()
        log.info("Kafka producer closed.")


if __name__ == "__main__":
    main()
