"""
Simulated Race Producer
Generates a realistic 57-lap F1 race with 20 drivers and streams it to Kafka.

Simulates:
  - Tire degradation curves per compound
  - Randomized pit stops with undercut/overcut logic
  - Safety car and VSC periods
  - Driver pace variation (natural spread across the grid)
  - Speed trap readings

Usage:
  python simulate_producer.py                  # default 5x speed
  REPLAY_SPEED=1 python simulate_producer.py   # real-time
  REPLAY_SPEED=20 python simulate_producer.py  # 20x faster
"""

import json
import logging
import os
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("simulate_producer")

# ── Config ────────────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_LAP_EVENTS = os.getenv("KAFKA_TOPIC_LAP_EVENTS", "f1.lap_events")
REPLAY_SPEED = float(os.getenv("REPLAY_SPEED", "5"))
TOTAL_LAPS = int(os.getenv("TOTAL_LAPS", "57"))
SESSION_KEY = os.getenv("SESSION_KEY", "2024_BahrainGP_R")

# ── Driver / Team definitions ─────────────────────────────────────────────────

DRIVERS = [
    {"number": "1",  "code": "VER", "team": "Red Bull Racing",  "base_pace": 93.5},
    {"number": "11", "code": "PER", "team": "Red Bull Racing",  "base_pace": 94.1},
    {"number": "16", "code": "LEC", "team": "Ferrari",          "base_pace": 94.0},
    {"number": "55", "code": "SAI", "team": "Ferrari",          "base_pace": 94.2},
    {"number": "44", "code": "HAM", "team": "Mercedes",         "base_pace": 94.4},
    {"number": "63", "code": "RUS", "team": "Mercedes",         "base_pace": 94.6},
    {"number": "4",  "code": "NOR", "team": "McLaren",          "base_pace": 94.8},
    {"number": "81", "code": "PIA", "team": "McLaren",          "base_pace": 95.0},
    {"number": "14", "code": "ALO", "team": "Aston Martin",     "base_pace": 95.2},
    {"number": "18", "code": "STR", "team": "Aston Martin",     "base_pace": 95.8},
    {"number": "10", "code": "GAS", "team": "Alpine",           "base_pace": 96.0},
    {"number": "31", "code": "OCO", "team": "Alpine",           "base_pace": 96.1},
    {"number": "23", "code": "ALB", "team": "Williams",         "base_pace": 96.3},
    {"number": "2",  "code": "SAR", "team": "Williams",         "base_pace": 97.0},
    {"number": "77", "code": "BOT", "team": "Kick Sauber",      "base_pace": 96.5},
    {"number": "24", "code": "ZHO", "team": "Kick Sauber",      "base_pace": 96.8},
    {"number": "20", "code": "MAG", "team": "Haas F1 Team",     "base_pace": 96.6},
    {"number": "27", "code": "HUL", "team": "Haas F1 Team",     "base_pace": 96.7},
    {"number": "3",  "code": "RIC", "team": "RB",               "base_pace": 96.2},
    {"number": "22", "code": "TSU", "team": "RB",               "base_pace": 96.4},
]

# Compound degradation: seconds added per lap on same set
COMPOUND_DEG = {
    "SOFT":   0.085,
    "MEDIUM": 0.045,
    "HARD":   0.022,
    "INTER":  0.030,
    "WET":    0.025,
}

# Compound base pace offset (SOFT is fastest)
COMPOUND_PACE_OFFSET = {
    "SOFT":   0.0,
    "MEDIUM": 0.6,
    "HARD":   1.2,
    "INTER":  3.0,
    "WET":    5.0,
}

# Pit stop time loss (seconds)
PIT_STOP_LOSS = 22.0
PIT_STOP_JITTER = 1.5

# Speed trap base (km/h) ± jitter
SPEED_TRAP_BASE = 310
SPEED_TRAP_JITTER = 12


# ── Driver state ──────────────────────────────────────────────────────────────

@dataclass
class DriverState:
    number: str
    code: str
    team: str
    base_pace: float

    position: int = 0
    lap_number: int = 0
    compound: str = "MEDIUM"
    tyre_life: int = 0
    pit_stops: int = 0
    total_time: float = 0.0            # cumulative race time in seconds
    gap_to_leader: float = 0.0
    is_retired: bool = False
    personal_best: float = float("inf")

    # Pit strategy: list of lap numbers to pit on
    pit_laps: list = field(default_factory=list)


def assign_strategies(drivers: list[DriverState], total_laps: int) -> None:
    """Assign a randomized 1 or 2-stop strategy to each driver."""
    for d in drivers:
        strategy_type = random.choices(["1stop", "2stop"], weights=[0.4, 0.6])[0]

        if strategy_type == "1stop":
            # Pit somewhere between lap 18-30
            pit1 = random.randint(18, 30)
            d.pit_laps = [pit1]
            d.compound = random.choice(["MEDIUM", "HARD"])
        else:
            pit1 = random.randint(14, 22)
            pit2 = random.randint(pit1 + 14, min(pit1 + 24, total_laps - 8))
            d.pit_laps = [pit1, pit2]
            # Stagger strategies: soft-medium-hard, medium-hard, etc.
            d.compound = random.choice(["SOFT", "MEDIUM"])


# ── Track status simulation ───────────────────────────────────────────────────

def get_track_status(lap: int, total_laps: int) -> str:
    """
    Randomly introduce safety car / VSC periods.
    Returns FIA track status code:
      1=green, 2=yellow, 4=SC, 6=VSC, 5=red flag
    """
    # Fixed SC/VSC events seeded by a deterministic roll per lap
    rng = random.Random(lap * 137)
    roll = rng.random()

    if roll < 0.012:
        return "4"   # Safety Car (~1.2% chance per lap)
    if roll < 0.030:
        return "6"   # VSC (~1.8% additional chance)
    if roll < 0.065:
        return "2"   # Yellow flag (~3.5% additional chance)
    return "1"       # Green


def track_status_time_penalty(status: str) -> float:
    """Extra time added to lap due to track conditions."""
    return {
        "1": 0.0,
        "2": random.uniform(0.5, 2.0),   # Yellow: minor loss
        "4": random.uniform(25.0, 35.0), # SC: large loss
        "6": random.uniform(12.0, 18.0), # VSC: medium loss
        "5": 0.0,
    }.get(status, 0.0)


# ── Lap time computation ──────────────────────────────────────────────────────

def compute_lap_time(driver: DriverState, lap: int, track_status: str) -> tuple[float, float, float, float]:
    """
    Returns (lap_time, sector1, sector2, sector3) in seconds.
    Models: base pace + compound offset + degradation + noise + track status.
    """
    base = driver.base_pace
    compound_offset = COMPOUND_PACE_OFFSET.get(driver.compound, 0.6)
    deg = COMPOUND_DEG.get(driver.compound, 0.045) * driver.tyre_life
    noise = random.gauss(0, 0.12)  # natural lap-to-lap variation
    status_penalty = track_status_time_penalty(track_status)

    lap_time = base + compound_offset + deg + noise + status_penalty

    # Sector split: roughly 30% / 36% / 34% of lap time with small jitter
    s1 = round(lap_time * random.uniform(0.285, 0.315), 3)
    s2 = round(lap_time * random.uniform(0.345, 0.375), 3)
    s3 = round(lap_time - s1 - s2, 3)

    return round(lap_time, 3), s1, s2, s3


# ── Kafka helpers ─────────────────────────────────────────────────────────────

def make_producer(retries: int = 10, delay: int = 5) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=3,
            )
            log.info("Connected to Kafka at %s", KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except NoBrokersAvailable:
            log.warning("Kafka not ready (attempt %d/%d) — retrying in %ds", attempt, retries, delay)
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after %d attempts" % retries)


def on_send_error(exc: Exception) -> None:
    log.error("Failed to send message: %s", exc)


def build_event(driver: DriverState, lap: int, lap_time: float,
                s1: float, s2: float, s3: float,
                track_status: str, is_pit_lap: bool) -> dict:
    is_pb = lap_time < driver.personal_best and not is_pit_lap and track_status == "1"
    if is_pb:
        driver.personal_best = lap_time

    speed_trap = round(SPEED_TRAP_BASE + random.uniform(-SPEED_TRAP_JITTER, SPEED_TRAP_JITTER), 1)
    # DRS-enabled drivers in clean air go slightly faster
    if driver.position <= 3 and driver.gap_to_leader < 1.0:
        speed_trap += random.uniform(2, 5)

    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "session_key": SESSION_KEY,
        "driver_number": driver.number,
        "driver_code": driver.code,
        "team": driver.team,
        "lap_number": lap,
        "lap_time_seconds": lap_time,
        "sector_1": s1,
        "sector_2": s2,
        "sector_3": s3,
        "compound": driver.compound,
        "tyre_life": driver.tyre_life,
        "position": driver.position,
        "gap_to_leader": round(driver.gap_to_leader, 3),
        "speed_trap": round(speed_trap, 1),
        "is_pit_lap": is_pit_lap,
        "is_personal_best": is_pb,
        "track_status": track_status,
    }


# ── Pit stop handling ─────────────────────────────────────────────────────────

COMPOUND_AFTER_PIT = {
    "SOFT":   ["MEDIUM", "HARD"],
    "MEDIUM": ["HARD", "SOFT"],
    "HARD":   ["MEDIUM", "SOFT"],
}

def do_pit_stop(driver: DriverState, laps_remaining: int) -> float:
    """Switch compound and return time lost in pit lane."""
    options = COMPOUND_AFTER_PIT.get(driver.compound, ["MEDIUM"])
    # If >20 laps remain, avoid going back on softs for degradation reasons
    if laps_remaining > 20:
        options = [c for c in options if c != "SOFT"] or options

    driver.compound = random.choice(options)
    driver.tyre_life = 0
    driver.pit_stops += 1
    return round(PIT_STOP_LOSS + random.uniform(-PIT_STOP_JITTER, PIT_STOP_JITTER), 2)


# ── Positions ─────────────────────────────────────────────────────────────────

def update_positions(drivers: list[DriverState]) -> None:
    """Sort active drivers by cumulative time and assign positions."""
    active = [d for d in drivers if not d.is_retired]
    active.sort(key=lambda d: d.total_time)
    leader_time = active[0].total_time
    for i, d in enumerate(active):
        d.position = i + 1
        d.gap_to_leader = round(d.total_time - leader_time, 3)


# ── Main simulation loop ──────────────────────────────────────────────────────

def simulate(producer: KafkaProducer) -> None:
    drivers = [
        DriverState(
            number=d["number"],
            code=d["code"],
            team=d["team"],
            base_pace=d["base_pace"] + random.gauss(0, 0.05),  # slight pace variation per race
        )
        for d in DRIVERS
    ]

    assign_strategies(drivers, TOTAL_LAPS)

    # Starting grid (small staggered time offsets to simulate formation lap gaps)
    for i, d in enumerate(drivers):
        d.position = i + 1
        d.total_time = i * 0.35   # ~0.35s gap between cars off the line

    log.info("Starting %d-lap simulation at %.0fx real-time speed", TOTAL_LAPS, REPLAY_SPEED)
    log.info("Producing to topic: %s", TOPIC_LAP_EVENTS)

    total_events = 0

    for lap in range(1, TOTAL_LAPS + 1):
        track_status = get_track_status(lap, TOTAL_LAPS)

        if track_status != "1":
            log.info("Lap %2d — Track status: %s", lap, {"2": "YELLOW", "4": "SAFETY CAR", "6": "VSC"}.get(track_status, track_status))

        lap_events = []

        for driver in drivers:
            if driver.is_retired:
                continue

            driver.lap_number = lap
            driver.tyre_life += 1

            # Pit stop
            is_pit_lap = lap in driver.pit_laps
            pit_loss = 0.0
            if is_pit_lap:
                pit_loss = do_pit_stop(driver, laps_remaining=TOTAL_LAPS - lap)

            lap_time, s1, s2, s3 = compute_lap_time(driver, lap, track_status)
            driver.total_time += lap_time + pit_loss

            event = build_event(driver, lap, lap_time, s1, s2, s3, track_status, is_pit_lap)
            lap_events.append((driver.code, event))

        update_positions(drivers)

        # Update gap_to_leader in events before sending (positions may have shifted)
        leader_time = min(d.total_time for d in drivers if not d.is_retired)
        for driver in drivers:
            if not driver.is_retired:
                # Patch the gap in the already-built event
                for code, evt in lap_events:
                    if code == driver.code:
                        evt["gap_to_leader"] = round(driver.total_time - leader_time, 3)
                        evt["position"] = driver.position

        # Send all events for this lap
        for code, evt in lap_events:
            producer.send(TOPIC_LAP_EVENTS, key=code, value=evt).add_errback(on_send_error)
            total_events += 1

        producer.flush()

        # Log lap summary
        leader = next(d for d in drivers if d.position == 1)
        p2 = next((d for d in drivers if d.position == 2), None)
        gap_str = f"+{p2.gap_to_leader:.3f}s" if p2 else "—"
        log.info(
            "Lap %2d/%d | Leader: %s (%s) | P2: %s %s | Status: %s | Events: %d",
            lap, TOTAL_LAPS, leader.code, leader.compound,
            p2.code if p2 else "—", gap_str, track_status, total_events,
        )

        # Sleep to simulate real-time pacing (based on average lap time ~95s)
        time.sleep(95.0 / REPLAY_SPEED)

    log.info("Simulation complete — %d total events produced", total_events)


def main() -> None:
    producer = make_producer()
    try:
        simulate(producer)
    except KeyboardInterrupt:
        log.info("Simulation stopped by user.")
    finally:
        producer.close()
        log.info("Kafka producer closed.")


if __name__ == "__main__":
    main()
