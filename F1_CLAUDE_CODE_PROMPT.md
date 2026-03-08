# F1 Race Intelligence Engine — Claude Code Master Prompt

Paste this entire prompt into Claude Code in your project directory.

---

## YOUR TASK

Build a complete, production-ready **F1 Race Intelligence Engine** — a real-time streaming application that ingests Formula 1 timing data, processes it through a Kafka + PyFlink pipeline, caches state in Redis, serves it via FastAPI WebSockets, and displays it on a React + ECharts dashboard with Claude AI-powered race commentary.

Everything must be **free to run** (local Docker infra + free API tiers). Build the full project from scratch inside the current directory.

---

## PROJECT STRUCTURE TO CREATE

```
f1-intelligence/
├── docker-compose.yml              # Kafka + Zookeeper + Flink + Redis + Grafana
├── .env.example                    # All env vars documented
├── README.md                       # Setup + run instructions
│
├── producer/                       # FastF1 data ingestion
│   ├── requirements.txt
│   ├── f1_producer.py              # Pulls FastF1 data → Kafka
│   └── simulate_producer.py        # Simulates live race (for offline dev)
│
├── processor/                      # PyFlink stream processing
│   ├── requirements.txt
│   ├── flink_processor.py          # Main Flink job
│   └── transformations/
│       ├── tire_degradation.py     # Tire deg rate per stint
│       ├── gap_calculator.py       # Gap to leader per lap
│       └── pit_window.py           # Undercut/overcut windows
│
├── backend/                        # FastAPI + WebSocket server
│   ├── requirements.txt
│   ├── main.py                     # FastAPI app entry
│   ├── websocket_manager.py        # WS connection manager
│   ├── redis_client.py             # Redis state reads
│   ├── claude_analyst.py           # Claude API integration
│   └── routers/
│       ├── stream.py               # WebSocket /ws/race endpoint
│       └── session.py              # REST: available sessions
│
└── frontend/                       # React + ECharts dashboard
    ├── package.json
    ├── vite.config.ts
    └── src/
        ├── App.tsx
        ├── hooks/
        │   └── useRaceStream.ts    # WebSocket hook
        ├── components/
        │   ├── Leaderboard.tsx     # Live position + gap chart
        │   ├── LapTimeChart.tsx    # ECharts line chart
        │   ├── TireStrategy.tsx    # Gantt-style tire timeline
        │   ├── SectorHeatmap.tsx   # Sector delta heatmap
        │   ├── SpeedTrace.tsx      # Speed vs distance
        │   └── AICommentary.tsx    # Claude insights panel
        └── styles/
            └── global.css
```

---

## PHASE 1 — DOCKER COMPOSE INFRASTRUCTURE

Create `docker-compose.yml` with these services:

```yaml
services:
  zookeeper:         # Apache Zookeeper (Kafka dependency)
  kafka:             # Apache Kafka (confluentinc/cp-kafka)
  kafka-ui:          # Provectuslabs Kafka UI on port 8080
  redis:             # Redis 7 alpine
  redis-commander:   # Redis web UI on port 8081
  jobmanager:        # Apache Flink JobManager (port 8082)
  taskmanager:       # Apache Flink TaskManager
```

Requirements:
- All services on a shared `f1-network` bridge network
- Kafka topic auto-created: `f1.lap_events`, `f1.race_state`, `f1.ai_insights`
- Health checks on all services
- Volumes for Kafka and Redis persistence
- Add a `Makefile` with shortcuts: `make up`, `make down`, `make logs`, `make topics`

---

## PHASE 2 — FASTF1 DATA PRODUCER

### `producer/f1_producer.py`
- Use `fastf1` Python library to load session data
- Support both **live timing** (during race weekend) and **historical replay** mode
- Produce to Kafka topic `f1.lap_events` with this message schema:

```json
{
  "timestamp": "ISO8601",
  "session_key": "2024_BahrainGP_R",
  "driver_number": "1",
  "driver_code": "VER",
  "team": "Red Bull Racing",
  "lap_number": 14,
  "lap_time_seconds": 95.234,
  "sector_1": 28.1,
  "sector_2": 34.6,
  "sector_3": 32.5,
  "compound": "MEDIUM",
  "tyre_life": 12,
  "position": 1,
  "gap_to_leader": 0.0,
  "speed_trap": 312.4,
  "is_pit_lap": false,
  "is_personal_best": true,
  "track_status": "1"
}
```

### `producer/simulate_producer.py`
- Simulates a full 57-lap race with all 20 drivers
- Randomizes realistic lap times with tire degradation curves
- Adds random pit stops, safety cars, and VSC periods
- Produces at configurable speed (1x, 5x, 10x real-time)
- This is critical for offline development without F1 API rate limits

---

## PHASE 3 — PYFLINK STREAM PROCESSOR

### `processor/flink_processor.py`
Create a PyFlink streaming job that:

1. **Consumes** from `f1.lap_events` Kafka topic
2. **Computes** these features per driver per lap:
   - Rolling 3-lap average lap time
   - Tire degradation rate (lap time delta per lap on same compound)
   - Gap to leader (calculated from position + lap time data)
   - Estimated laps remaining on current compound before mandatory pit
   - Undercut threat score (are drivers behind within pit stop window)
3. **Enriches** each event with computed features
4. **Produces** enriched events to `f1.race_state` Kafka topic
5. **Writes** current race leaderboard snapshot to Redis key `race:leaderboard`

Redis data structure:
```
race:leaderboard          → JSON list of all drivers sorted by position
race:driver:{code}        → JSON driver state (latest lap, tires, gaps)
race:session              → session metadata
race:lap_history:{code}   → Redis list of last 20 lap times per driver
```

Use PyFlink Table API where possible for cleaner SQL-style transformations.

---

## PHASE 4 — FASTAPI BACKEND

### `backend/main.py`
FastAPI app with:

**REST Endpoints:**
- `GET /api/sessions` — list available F1 sessions (from FastF1 cache)
- `GET /api/session/{key}` — session metadata
- `GET /api/leaderboard` — current leaderboard snapshot from Redis
- `GET /api/driver/{code}/laps` — lap history for driver

**WebSocket Endpoints:**
- `WS /ws/race` — streams live race state updates to all connected clients
  - Broadcasts every time Redis state changes (poll Redis every 500ms)
  - Message types: `leaderboard_update`, `lap_event`, `ai_insight`, `session_info`

### `backend/claude_analyst.py`
- Calls Claude API (`claude-sonnet-4-20250514`) every 5 laps OR on key events
- Key events: pit stop, fastest lap, position change, safety car
- System prompt makes Claude act as a sharp F1 race analyst
- Produces insights to `f1.ai_insights` Kafka topic AND broadcasts via WebSocket
- Rate limit: max 1 call per 30 seconds to stay within free tier

Claude system prompt to use:
```
You are an expert F1 race analyst with deep knowledge of racing strategy, 
tire compounds, and aerodynamics. You receive real-time race telemetry and 
provide sharp, concise strategic insights (2-3 sentences max). Focus on:
- Tire strategy implications
- Undercut/overcut opportunities  
- Gap management and pit windows
- Anomalies in pace (damage, traffic, setup issues)
Be direct, technical, and insightful. Never be vague.
```

---

## PHASE 5 — REACT + ECHARTS FRONTEND

### Design Direction
**Aesthetic: Dark, telemetry-terminal meets luxury motorsport**
- Background: near-black `#080B12` with subtle carbon-fiber texture via CSS
- Primary accent: F1 red `#E8002D`
- Secondary: `#00D4AA` (fastest lap purple traditionally, but use teal for contrast)
- Font: `Rajdhani` (display/headers) + `JetBrains Mono` (data/numbers) from Google Fonts
- Layout: Dense data grid, inspired by real F1 timing screens
- Animations: Smooth position change transitions, pulse on new lap data

### `frontend/src/hooks/useRaceStream.ts`
WebSocket hook that:
- Connects to `ws://localhost:8000/ws/race`
- Auto-reconnects with exponential backoff
- Dispatches typed events to React state
- Exposes: `leaderboard`, `lapHistory`, `aiInsights`, `connectionStatus`

### Components to build:

**1. `Leaderboard.tsx`**
- Full-width table: Pos | Driver | Team | Gap | Last Lap | Tire + Age | Pit Stops
- Color-code by team (Red Bull blue, Ferrari red, Mercedes silver, etc.)
- Animate position changes with slide transitions
- ECharts horizontal bar chart showing gaps to leader (updates live)

**2. `LapTimeChart.tsx`**
- ECharts line chart with one series per driver
- X-axis: Lap number, Y-axis: Lap time in seconds
- Toggle drivers on/off via legend click
- Mark pit stop laps with a vertical band
- Highlight personal bests with a star marker
- Smooth animation on new data points

**3. `TireStrategy.tsx`**
- Custom ECharts Gantt chart showing compound history per driver
- Color compounds: SOFT=red, MEDIUM=yellow, HARD=white/grey, INTER=green, WET=blue
- X-axis: laps, Y-axis: drivers sorted by position
- Show current tire age as a degradation gradient (fresh→worn)

**4. `SectorHeatmap.tsx`**
- ECharts heatmap: drivers (Y) vs sectors S1/S2/S3 (X)
- Color: green = fastest, red = slowest, relative to session best
- Updates every lap

**5. `AICommentary.tsx`**
- Terminal-style scrolling feed of Claude insights
- Each insight has: timestamp, trigger event, insight text
- Animate new insights sliding in from bottom
- Tag insights by type: STRATEGY 📊 | PACE ⚡ | PIT 🔧 | ALERT ⚠️

**6. `SpeedTrace.tsx`** (bonus)
- ECharts line chart of speed trap readings per driver over race distance
- Useful for spotting damage/drag issues

### Layout
```
┌─────────────────────────────────────────────────────┐
│  🏎️ F1 INTELLIGENCE ENGINE   [Session] [Status] [Lap]│
├──────────────────────┬──────────────────────────────┤
│                      │                              │
│    LEADERBOARD       │      LAP TIME CHART          │
│    (left 40%)        │      (right 60%)             │
│                      │                              │
├──────────────────────┴──────────────────────────────┤
│   TIRE STRATEGY TIMELINE (full width Gantt)         │
├──────────────────┬──────────────────────────────────┤
│  SECTOR HEATMAP  │   AI COMMENTARY (Claude feed)    │
│  (left 35%)      │   (right 65%)                    │
└──────────────────┴──────────────────────────────────┘
```

---

## PHASE 6 — ENVIRONMENT + CONFIGURATION

### `.env.example`
```bash
# Anthropic
ANTHROPIC_API_KEY=your_key_here

# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC_LAP_EVENTS=f1.lap_events
KAFKA_TOPIC_RACE_STATE=f1.race_state
KAFKA_TOPIC_AI_INSIGHTS=f1.ai_insights

# Redis
REDIS_HOST=localhost
REDIS_PORT=6379

# FastF1
FASTF1_CACHE_DIR=./f1_cache
F1_SEASON=2024
F1_SESSION_MODE=simulate  # 'live' | 'replay' | 'simulate'

# Backend
BACKEND_PORT=8000
AI_COMMENTARY_INTERVAL_LAPS=5
AI_COMMENTARY_MIN_INTERVAL_SECONDS=30
```

---

## PHASE 7 — README

Write a comprehensive `README.md` with:

1. **Architecture diagram** (ASCII art)
2. **Prerequisites**: Docker, Python 3.11+, Node 18+, Anthropic API key
3. **Quick Start** (5 commands to get running):
   ```bash
   git clone ...
   cp .env.example .env  # add your ANTHROPIC_API_KEY
   make up               # start all Docker services
   make simulate         # start simulated race data
   cd frontend && npm install && npm run dev
   ```
4. **How to use with real F1 data** (FastF1 live timing setup)
5. **Kafka topics explained**
6. **Component breakdown**
7. **Extending the project** section

---

## IMPLEMENTATION RULES FOR CLAUDE CODE

1. **Build all phases in order** — don't skip ahead
2. **Test each phase** before moving to the next:
   - After Phase 1: `docker-compose up` must succeed
   - After Phase 2: `python simulate_producer.py` must produce to Kafka
   - After Phase 3: Flink job must read and write to Redis
   - After Phase 4: `curl localhost:8000/api/leaderboard` must return data
   - After Phase 5: Dashboard must show live-updating charts
3. **Use these exact package versions** to avoid conflicts:
   - `fastf1==3.3.9`
   - `kafka-python==2.0.2`
   - `apache-flink==1.18.1`
   - `fastapi==0.111.0`
   - `redis==5.0.4`
   - `anthropic==0.28.0`
   - `echarts` (via npm: `echarts@5.5.0`, `echarts-for-react@3.0.2`)
4. **Error handling**: All Kafka consumers must handle connection failures gracefully with retry logic
5. **The simulate_producer.py is the MVP** — make sure this works perfectly as it's needed for demo without live F1 weekend
6. **TypeScript strict mode** for frontend — no `any` types
7. **All secrets via environment variables** — never hardcoded

---

## START HERE

Begin with Phase 1. Create the `docker-compose.yml` and `Makefile` first. Verify services start. Then proceed phase by phase.

Ask me if you need clarification on any component before building it.
