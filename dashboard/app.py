import asyncio
import csv
import io
import json
import os
import random
import re
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import psycopg2
import psycopg2.extras
import requests
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient
from kafka.errors import KafkaError

try:
    from kafka.errors import NoBrokersAvailable
except ImportError:
    from kafka.errors import BrokerNotAvailableError as NoBrokersAvailable
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

WEATHER_API_KEY = os.getenv("WEATHER_API_KEY", "").strip()
if WEATHER_API_KEY.lower() in {"your_weatherapi_key_here", "replace_me", "changeme"}:
    WEATHER_API_KEY = ""
DEFAULT_CITY = os.getenv("WEATHER_CITY", "SALEM").strip() or "SALEM"
FETCH_INTERVAL = int(os.getenv("FETCH_INTERVAL_SECONDS", "10"))

KAFKA_BOOTSTRAP = [
    s.strip() for s in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092").split(",") if s.strip()
]
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "weather")
KAFKA_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "weather-group")
KAFKA_UI_URL = os.getenv("KAFKA_UI_URL", "http://localhost:8080")

PG_DB = os.getenv("POSTGRES_DB", "weatherdb")
PG_USER = os.getenv("POSTGRES_USER", "user")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "password")
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")

ALLOWED_SORT_COLUMNS = {
    "id": "id",
    "city": "city",
    "temperature": "temperature",
    "condition": "condition",
    "humidity": "humidity",
    "wind_kph": "wind_kph",
    "timestamp": "timestamp",
}

CITY_PRESETS = {
    "Salem": {"region": "Tamil Nadu", "country": "India", "base_temp": 31.2, "humidity": 56, "wind": 11.5},
    "Chennai": {"region": "Tamil Nadu", "country": "India", "base_temp": 32.8, "humidity": 71, "wind": 18.2},
    "Bengaluru": {"region": "Karnataka", "country": "India", "base_temp": 24.6, "humidity": 62, "wind": 13.0},
    "Mumbai": {"region": "Maharashtra", "country": "India", "base_temp": 29.8, "humidity": 76, "wind": 19.4},
    "London": {"region": "Greater London", "country": "United Kingdom", "base_temp": 14.2, "humidity": 68, "wind": 16.5},
    "Tokyo": {"region": "Tokyo", "country": "Japan", "base_temp": 19.5, "humidity": 58, "wind": 12.8},
    "Singapore": {"region": "Singapore", "country": "Singapore", "base_temp": 30.4, "humidity": 79, "wind": 14.2},
}

SIM_CONDITIONS = [
    "Clear",
    "Partly cloudy",
    "Sunny",
    "Scattered clouds",
    "Light breeze",
    "Overcast",
    "Light rain",
    "Mist",
]


class PublishRequest(BaseModel):
    city: str = Field(default=DEFAULT_CITY, min_length=1, max_length=64)
    cities: Optional[list[str]] = Field(default=None)
    mode: str = Field(default="live", pattern="^(live|simulated)$")
    temperature: Optional[float] = Field(default=None, ge=-60, le=65)
    condition: Optional[str] = Field(default=None, max_length=64)
    humidity: Optional[float] = Field(default=None, ge=0, le=100)
    wind_kph: Optional[float] = Field(default=None, ge=0, le=300)


class CityCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=64)
    publish_now: bool = Field(default=True)
    mode: str = Field(default="live", pattern="^(live|simulated)$")


class CityUpdateRequest(BaseModel):
    active: bool


class RuntimeState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.kafka_messages: deque[dict[str, Any]] = deque(maxlen=150)
        self.kafka_connected: bool = False
        self.kafka_error: Optional[str] = None
        self.kafka_partitions: int = 0
        self.kafka_total_offsets: int = 0
        self.kafka_consumer_offset: Optional[int] = None
        self.kafka_lag: Optional[int] = None
        self.last_kafka_message_at: Optional[str] = None
        self.last_kafka_event_seq: int = 0
        self.manual_published_count: int = 0
        self.producer_lock = threading.Lock()
        self.producer: Optional[KafkaProducer] = None
        self.pg_lock = threading.Lock()
        self.pg_conn: Optional[Any] = None
        self.pg_schema_ready: bool = False
        self.stop_event = threading.Event()
        self.started_at = datetime.now(timezone.utc).isoformat()
        self.last_group_check = 0.0

    def record_kafka_message(self, entry: dict[str, Any]) -> None:
        with self.lock:
            self.kafka_messages.appendleft(entry)
            self.last_kafka_event_seq += 1
            self.last_kafka_message_at = entry["received_at"]

    def get_kafka_messages(self, limit: int = 40, search: str = "") -> list[dict[str, Any]]:
        with self.lock:
            items = list(self.kafka_messages)
        if search:
            q = search.strip().lower()
            items = [
                item
                for item in items
                if q in json.dumps(item.get("payload", {})).lower()
                or q in str(item.get("city", "")).lower()
                or q in str(item.get("condition", "")).lower()
                or q in str(item.get("offset", "")).lower()
            ]
        return items[:limit]

    def get_kafka_snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "connected": self.kafka_connected,
                "error": self.kafka_error,
                "bootstrap_servers": ", ".join(KAFKA_BOOTSTRAP),
                "topic": KAFKA_TOPIC,
                "consumer_group": KAFKA_GROUP,
                "partitions": self.kafka_partitions,
                "total_offsets": self.kafka_total_offsets,
                "consumer_offset": self.kafka_consumer_offset,
                "lag": self.kafka_lag,
                "buffered_messages": len(self.kafka_messages),
                "last_message_at": self.last_kafka_message_at,
                "event_seq": self.last_kafka_event_seq,
                "manual_published_count": self.manual_published_count,
            }


state = RuntimeState()


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _format_kafka_record(msg: Any) -> dict[str, Any]:
    raw = msg.value if isinstance(msg.value, dict) else {"raw": str(msg.value)}
    loc = raw.get("location", {}) if isinstance(raw.get("location"), dict) else {}
    cur = raw.get("current", {}) if isinstance(raw.get("current"), dict) else {}
    meta = raw.get("_meta", {}) if isinstance(raw.get("_meta"), dict) else {}
    ts_ms = getattr(msg, "timestamp", None)
    broker_ts = (
        datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).isoformat()
        if isinstance(ts_ms, (int, float)) and ts_ms > 0
        else _utc_now_iso()
    )
    return {
        "partition": msg.partition,
        "offset": msg.offset,
        "key": msg.key.decode("utf-8", errors="replace") if msg.key else None,
        "broker_timestamp": broker_ts,
        "received_at": _utc_now_iso(),
        "size_bytes": len(json.dumps(raw).encode("utf-8")),
        "city": loc.get("name", "Unknown"),
        "region": loc.get("region", ""),
        "country": loc.get("country", ""),
        "temperature": cur.get("temp_c"),
        "humidity": cur.get("humidity"),
        "wind_kph": cur.get("wind_kph"),
        "condition": (cur.get("condition") or {}).get("text", "Unknown"),
        "mode": meta.get("mode", "live"),
        "source": meta.get("source", "producer"),
        "payload": raw,
    }


def _refresh_kafka_metadata(consumer: KafkaConsumer) -> None:
    parts = consumer.partitions_for_topic(KAFKA_TOPIC)
    if not parts:
        with state.lock:
            state.kafka_partitions = 0
            state.kafka_total_offsets = 0
            state.kafka_consumer_offset = None
            state.kafka_lag = None
        return

    tps = [TopicPartition(KAFKA_TOPIC, p) for p in sorted(parts)]
    end_offsets = consumer.end_offsets(tps)
    total_end = sum(end_offsets.values())

    consumer_offset_total: Optional[int] = None
    lag_total: Optional[int] = None
    now = time.monotonic()
    if now - state.last_group_check >= 4.0:
        state.last_group_check = now
        admin = None
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                request_timeout_ms=2500,
            )
            if hasattr(admin, "list_consumer_group_offsets"):
                group_offsets = admin.list_consumer_group_offsets(KAFKA_GROUP)
            elif hasattr(admin, "list_group_offsets"):
                raw_res = admin.list_group_offsets({KAFKA_GROUP: tps})
                group_offsets = raw_res.get(KAFKA_GROUP, {}) if isinstance(raw_res, dict) else {}
            else:
                group_offsets = {}
            committed_sum = 0
            found = False
            for tp in tps:
                meta = group_offsets.get(tp)
                offset_val = getattr(meta, "offset", meta) if meta is not None else None
                if isinstance(offset_val, int) and offset_val >= 0:
                    committed_sum += offset_val
                    found = True
            if found:
                consumer_offset_total = committed_sum
                lag_total = max(0, total_end - committed_sum)
        except Exception:
            pass
        finally:
            if admin is not None:
                try:
                    admin.close()
                except Exception:
                    pass
    else:
        with state.lock:
            consumer_offset_total = state.kafka_consumer_offset
            lag_total = (
                max(0, total_end - consumer_offset_total)
                if consumer_offset_total is not None
                else None
            )

    with state.lock:
        state.kafka_partitions = len(tps)
        state.kafka_total_offsets = int(total_end)
        state.kafka_consumer_offset = int(consumer_offset_total) if consumer_offset_total is not None else None
        state.kafka_lag = int(lag_total) if lag_total is not None else None


def kafka_inspector_loop() -> None:
    """Read-only Kafka listener that seeds recent messages and tails new ones without joining weather-group."""
    while not state.stop_event.is_set():
        consumer = None
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_deserializer=lambda x: json.loads(x.decode("utf-8")),
                group_id=None,
                enable_auto_commit=False,
                consumer_timeout_ms=1000,
                request_timeout_ms=5000,
            )
            parts = consumer.partitions_for_topic(KAFKA_TOPIC)
            if not parts:
                with state.lock:
                    state.kafka_connected = True
                    state.kafka_error = f"Waiting for topic '{KAFKA_TOPIC}' to receive events"
                    state.kafka_partitions = 0
                consumer.close()
                time.sleep(2.5)
                continue

            tps = [TopicPartition(KAFKA_TOPIC, p) for p in sorted(parts)]
            consumer.assign(tps)
            beginning = consumer.beginning_offsets(tps)
            ending = consumer.end_offsets(tps)
            for tp in tps:
                start_offset = max(beginning.get(tp, 0), ending.get(tp, 0) - 35)
                consumer.seek(tp, start_offset)

            with state.lock:
                state.kafka_connected = True
                state.kafka_error = None

            _refresh_kafka_metadata(consumer)

            # Seed existing tail messages cleanly
            last_meta_refresh = time.monotonic()
            while not state.stop_event.is_set():
                records = consumer.poll(timeout_ms=800, max_records=40)
                if records:
                    for _, msgs in records.items():
                        for msg in msgs:
                            state.record_kafka_message(_format_kafka_record(msg))
                if time.monotonic() - last_meta_refresh >= 2.0:
                    _refresh_kafka_metadata(consumer)
                    last_meta_refresh = time.monotonic()
        except NoBrokersAvailable as exc:
            with state.lock:
                state.kafka_connected = False
                state.kafka_error = f"Broker unreachable ({exc.__class__.__name__})"
            time.sleep(3.0)
        except Exception as exc:
            with state.lock:
                state.kafka_connected = False
                state.kafka_error = str(exc)[:180]
            time.sleep(3.0)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass


def get_producer() -> KafkaProducer:
    with state.producer_lock:
        if state.producer is None:
            state.producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                request_timeout_ms=5000,
            )
        return state.producer


def reset_producer() -> None:
    with state.producer_lock:
        if state.producer is not None:
            try:
                state.producer.close(timeout=2)
            except Exception:
                pass
            state.producer = None


def _ensure_pg_schema(conn: Any) -> None:
    if state.pg_schema_ready:
        return
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS weather_data (
                id SERIAL PRIMARY KEY,
                city TEXT,
                temperature FLOAT,
                condition TEXT,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        cur.execute("ALTER TABLE weather_data ADD COLUMN IF NOT EXISTS humidity FLOAT")
        cur.execute("ALTER TABLE weather_data ADD COLUMN IF NOT EXISTS wind_kph FLOAT")
        cur.execute("ALTER TABLE weather_data ADD COLUMN IF NOT EXISTS feelslike_c FLOAT")
        cur.execute("ALTER TABLE weather_data ADD COLUMN IF NOT EXISTS region TEXT")
        cur.execute("ALTER TABLE weather_data ADD COLUMN IF NOT EXISTS country TEXT")
        cur.execute("ALTER TABLE weather_data ADD COLUMN IF NOT EXISTS source TEXT DEFAULT 'live'")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS tracked_cities (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                active BOOLEAN NOT NULL DEFAULT TRUE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        cur.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_tracked_cities_lower_name ON tracked_cities (LOWER(name))"
        )
        cur.execute("SELECT COUNT(*) FROM tracked_cities")
        if int((cur.fetchone() or [0])[0]) == 0 and DEFAULT_CITY:
            cur.execute(
                "INSERT INTO tracked_cities (name, active) VALUES (%s, TRUE) ON CONFLICT DO NOTHING",
                (DEFAULT_CITY.title(),),
            )
    conn.commit()
    state.pg_schema_ready = True


def _run_pg_query(fn: Any) -> tuple[Any, Optional[str]]:
    """Execute a callable receiving a psycopg2 connection, reconnecting seamlessly if needed."""
    with state.pg_lock:
        for attempt in range(2):
            try:
                if state.pg_conn is None or state.pg_conn.closed != 0:
                    state.pg_conn = psycopg2.connect(
                        dbname=PG_DB,
                        user=PG_USER,
                        password=PG_PASSWORD,
                        host=PG_HOST,
                        port=PG_PORT,
                        connect_timeout=3,
                    )
                    state.pg_schema_ready = False
                _ensure_pg_schema(state.pg_conn)
                result = fn(state.pg_conn)
                return result, None
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
                try:
                    if state.pg_conn is not None:
                        state.pg_conn.close()
                except Exception:
                    pass
                state.pg_conn = None
                state.pg_schema_ready = False
                if attempt == 1:
                    return None, str(exc).strip()[:180]
            except Exception as exc:
                try:
                    if state.pg_conn is not None and state.pg_conn.closed == 0:
                        state.pg_conn.rollback()
                except Exception:
                    pass
                return None, str(exc).strip()[:180]
    return None, "Database query failed"


def _serialize_row(row: dict[str, Any]) -> dict[str, Any]:
    ts = row.get("timestamp")
    return {
        "id": row.get("id"),
        "city": row.get("city") or "Unknown",
        "region": row.get("region") or "",
        "country": row.get("country") or "",
        "temperature": round(float(row["temperature"]), 1) if row.get("temperature") is not None else None,
        "feelslike_c": round(float(row["feelslike_c"]), 1) if row.get("feelslike_c") is not None else None,
        "humidity": round(float(row["humidity"]), 0) if row.get("humidity") is not None else None,
        "wind_kph": round(float(row["wind_kph"]), 1) if row.get("wind_kph") is not None else None,
        "condition": row.get("condition") or "Unknown",
        "source": row.get("source") or "live",
        "timestamp": ts.isoformat() if isinstance(ts, datetime) else str(ts) if ts else None,
    }


def fetch_overview_data(limit: int = 30, city: str = "") -> dict[str, Any]:
    kafka_info = state.get_kafka_snapshot()

    def query(conn: Any) -> dict[str, Any]:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT COUNT(*) AS total, MAX(timestamp) AS latest_ts FROM weather_data")
            totals = cur.fetchone() or {"total": 0, "latest_ts": None}

            cur.execute(
                """
                SELECT DISTINCT city
                FROM weather_data
                WHERE city IS NOT NULL AND city <> ''
                ORDER BY city ASC
                """
            )
            data_cities = [r["city"] for r in cur.fetchall()]

            cur.execute(
                """
                SELECT id, name, active, created_at
                FROM tracked_cities
                ORDER BY id ASC
                """
            )
            tracked = [
                {
                    "id": int(r["id"]),
                    "name": r["name"],
                    "active": bool(r["active"]),
                    "created_at": r["created_at"].isoformat()
                    if isinstance(r.get("created_at"), datetime)
                    else None,
                }
                for r in cur.fetchall()
            ]
            # Union of data cities and tracked cities preserving nice ordering
            seen_lower: set[str] = set()
            cities: list[str] = []
            for name in [t["name"] for t in tracked] + data_cities:
                low = name.lower()
                if low not in seen_lower:
                    seen_lower.add(low)
                    cities.append(name)

            filter_sql = ""
            params: list[Any] = []
            if city:
                filter_sql = "WHERE LOWER(city) = LOWER(%s)"
                params.append(city)

            cur.execute(
                f"""
                SELECT
                    COUNT(*) AS count,
                    AVG(temperature) AS avg_temp,
                    MIN(temperature) AS min_temp,
                    MAX(temperature) AS max_temp,
                    AVG(humidity) AS avg_humidity,
                    AVG(wind_kph) AS avg_wind
                FROM weather_data
                {filter_sql}
                """,
                params,
            )
            stats = cur.fetchone() or {}

            cur.execute(
                f"""
                SELECT id, city, region, country, temperature, feelslike_c, humidity, wind_kph, condition, source, timestamp
                FROM weather_data
                {filter_sql}
                ORDER BY id DESC
                LIMIT 1
                """,
                params,
            )
            latest_row = cur.fetchone()

            if limit > 0:
                cur.execute(
                    f"""
                    SELECT id, city, region, country, temperature, feelslike_c, humidity, wind_kph, condition, source, timestamp
                    FROM weather_data
                    {filter_sql}
                    ORDER BY id DESC
                    LIMIT %s
                    """,
                    [*params, limit],
                )
            else:
                cur.execute(
                    f"""
                    SELECT id, city, region, country, temperature, feelslike_c, humidity, wind_kph, condition, source, timestamp
                    FROM weather_data
                    {filter_sql}
                    ORDER BY id DESC
                    LIMIT 500
                    """,
                    params,
                )
            series_desc = cur.fetchall()

            cur.execute(
                f"""
                SELECT COALESCE(NULLIF(condition, ''), 'Unknown') AS condition, COUNT(*) AS count
                FROM weather_data
                {filter_sql}
                GROUP BY 1
                ORDER BY count DESC
                LIMIT 6
                """,
                params,
            )
            conditions = [
                {"condition": r["condition"], "count": int(r["count"])} for r in cur.fetchall()
            ]

            # Recent 1-minute throughput count
            cur.execute(
                "SELECT COUNT(*) AS per_min FROM weather_data WHERE timestamp >= NOW() - INTERVAL '1 minute'"
            )
            per_min = int((cur.fetchone() or {}).get("per_min") or 0)

            return {
                "total_records": int(totals.get("total") or 0),
                "latest_insert_at": totals["latest_ts"].isoformat()
                if isinstance(totals.get("latest_ts"), datetime)
                else None,
                "filtered_count": int(stats.get("count") or 0),
                "avg_temp": round(float(stats["avg_temp"]), 1) if stats.get("avg_temp") is not None else None,
                "min_temp": round(float(stats["min_temp"]), 1) if stats.get("min_temp") is not None else None,
                "max_temp": round(float(stats["max_temp"]), 1) if stats.get("max_temp") is not None else None,
                "avg_humidity": round(float(stats["avg_humidity"]), 0)
                if stats.get("avg_humidity") is not None
                else None,
                "avg_wind": round(float(stats["avg_wind"]), 1) if stats.get("avg_wind") is not None else None,
                "throughput_per_min": per_min,
                "cities": cities,
                "tracked_cities": tracked,
                "latest": _serialize_row(latest_row) if latest_row else None,
                "series": [_serialize_row(r) for r in reversed(series_desc)],
                "recent": [_serialize_row(r) for r in series_desc[:10]],
                "conditions": conditions,
            }

    pg_data, pg_error = _run_pg_query(query)
    if pg_data is None:
        pg_data = {
            "total_records": 0,
            "latest_insert_at": None,
            "filtered_count": 0,
            "avg_temp": None,
            "min_temp": None,
            "max_temp": None,
            "avg_humidity": None,
            "avg_wind": None,
            "throughput_per_min": 0,
            "cities": [],
            "tracked_cities": [],
            "latest": None,
            "series": [],
            "recent": [],
            "conditions": [],
        }

    return {
        "generated_at": _utc_now_iso(),
        "config": {
            "default_city": DEFAULT_CITY,
            "fetch_interval_seconds": FETCH_INTERVAL,
            "kafka_ui_url": KAFKA_UI_URL,
            "weather_api_configured": bool(WEATHER_API_KEY),
            "city_presets": list(CITY_PRESETS.keys()),
        },
        "postgres": {
            "connected": pg_error is None,
            "error": pg_error,
            "host": f"{PG_HOST}:{PG_PORT}",
            "database": PG_DB,
            "table": "weather_data",
            "total_records": pg_data["total_records"],
            "latest_insert_at": pg_data["latest_insert_at"],
            "throughput_per_min": pg_data["throughput_per_min"],
        },
        "kafka": kafka_info,
        "metrics": {
            "filtered_count": pg_data["filtered_count"],
            "avg_temp": pg_data["avg_temp"],
            "min_temp": pg_data["min_temp"],
            "max_temp": pg_data["max_temp"],
            "avg_humidity": pg_data["avg_humidity"],
            "avg_wind": pg_data["avg_wind"],
        },
        "cities": pg_data["cities"],
        "tracked_cities": pg_data["tracked_cities"],
        "latest": pg_data["latest"],
        "series": pg_data["series"],
        "recent": pg_data["recent"],
        "conditions": pg_data["conditions"],
        "latest_kafka_events": state.get_kafka_messages(limit=8),
    }


def _build_simulated_payload(req: PublishRequest) -> dict[str, Any]:
    city_clean = req.city.strip().title()
    preset = CITY_PRESETS.get(
        city_clean,
        {"region": "Demo Region", "country": "Simulated", "base_temp": 26.5, "humidity": 60, "wind": 12.0},
    )
    temp = (
        round(float(req.temperature), 1)
        if req.temperature is not None
        else round(preset["base_temp"] + random.uniform(-2.4, 2.8), 1)
    )
    humidity = (
        int(round(req.humidity))
        if req.humidity is not None
        else int(max(15, min(98, preset["humidity"] + random.randint(-9, 9))))
    )
    wind = (
        round(float(req.wind_kph), 1)
        if req.wind_kph is not None
        else round(max(1.0, preset["wind"] + random.uniform(-4.5, 5.5)), 1)
    )
    condition = (req.condition or "").strip() or random.choice(SIM_CONDITIONS)
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M")

    return {
        "location": {
            "name": city_clean,
            "region": preset["region"],
            "country": preset["country"],
            "localtime": now_str,
        },
        "current": {
            "temp_c": temp,
            "feelslike_c": round(temp + (1.4 if humidity > 68 else -0.6), 1),
            "humidity": humidity,
            "wind_kph": wind,
            "condition": {"text": condition},
        },
        "_meta": {
            "source": "dashboard",
            "mode": "simulated",
            "published_at": _utc_now_iso(),
        },
    }


def _sanitize_error(exc: Exception) -> str:
    """Strip any API key query parameter before returning error text to the UI."""
    msg = str(exc)
    msg = re.sub(r"([?&]key=)[^&\s'\"]+", r"\1***", msg, flags=re.IGNORECASE)
    if WEATHER_API_KEY:
        msg = msg.replace(WEATHER_API_KEY, "***")
    return msg


def _fetch_live_payload(city: str) -> dict[str, Any]:
    if not WEATHER_API_KEY:
        raise RuntimeError(
            "WEATHER_API_KEY is not configured in .env. Add a valid key from weatherapi.com and restart, or use Simulated mode."
        )
    url = f"http://api.weatherapi.com/v1/current.json?key={WEATHER_API_KEY}&q={city}&aqi=no"
    try:
        resp = requests.get(url, timeout=8)
        if resp.status_code in (401, 403):
            raise RuntimeError(
                "WeatherAPI rejected the API key (401/403). Check WEATHER_API_KEY in .env and restart, or use Simulated mode."
            )
        resp.raise_for_status()
        data = resp.json()
    except RuntimeError:
        raise
    except Exception as exc:
        raise RuntimeError(_sanitize_error(exc))
    if "error" in data:
        raise RuntimeError(_sanitize_error(Exception(data["error"].get("message", "WeatherAPI returned an error"))))
    data["_meta"] = {
        "source": "dashboard",
        "mode": "live",
        "published_at": _utc_now_iso(),
    }
    return data


@asynccontextmanager
async def lifespan(_: FastAPI):
    inspector = threading.Thread(target=kafka_inspector_loop, name="kafka-inspector", daemon=True)
    inspector.start()
    yield
    state.stop_event.set()
    reset_producer()
    with state.pg_lock:
        if state.pg_conn is not None:
            try:
                state.pg_conn.close()
            except Exception:
                pass
            state.pg_conn = None


app = FastAPI(title="Weather Stream Monitor", version="1.0.0", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(str(STATIC_DIR / "index.html"))


@app.get("/api/health")
def health() -> dict[str, Any]:
    overview = fetch_overview_data(limit=1)
    return {
        "status": "ok",
        "uptime_since": state.started_at,
        "kafka_connected": overview["kafka"]["connected"],
        "postgres_connected": overview["postgres"]["connected"],
    }


@app.get("/api/overview")
def api_overview(
    limit: int = Query(default=30, ge=0, le=500),
    city: str = Query(default="", max_length=64),
) -> dict[str, Any]:
    return fetch_overview_data(limit=limit, city=city.strip())


@app.get("/api/records")
def api_records(
    limit: int = Query(default=40, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    city: str = Query(default="", max_length=64),
    search: str = Query(default="", max_length=100),
    sort_by: str = Query(default="id"),
    sort_dir: str = Query(default="desc", pattern="^(asc|desc)$"),
) -> dict[str, Any]:
    sort_col = ALLOWED_SORT_COLUMNS.get(sort_by, "id")
    direction = "ASC" if sort_dir == "asc" else "DESC"

    def query(conn: Any) -> dict[str, Any]:
        clauses: list[str] = []
        params: list[Any] = []
        if city.strip():
            clauses.append("LOWER(city) = LOWER(%s)")
            params.append(city.strip())
        if search.strip():
            like = f"%{search.strip()}%"
            clauses.append("(city ILIKE %s OR condition ILIKE %s OR COALESCE(source, '') ILIKE %s)")
            params.extend([like, like, like])
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(f"SELECT COUNT(*) AS total FROM weather_data {where_sql}", params)
            total = int((cur.fetchone() or {}).get("total") or 0)

            cur.execute(
                f"""
                SELECT id, city, region, country, temperature, feelslike_c, humidity, wind_kph, condition, source, timestamp
                FROM weather_data
                {where_sql}
                ORDER BY {sort_col} {direction}, id DESC
                LIMIT %s OFFSET %s
                """,
                [*params, limit, offset],
            )
            rows = [_serialize_row(r) for r in cur.fetchall()]

            cur.execute(
                """
                SELECT
                    city,
                    COUNT(*) AS count,
                    ROUND(AVG(temperature)::numeric, 1) AS avg_temp,
                    ROUND(MIN(temperature)::numeric, 1) AS min_temp,
                    ROUND(MAX(temperature)::numeric, 1) AS max_temp
                FROM weather_data
                GROUP BY city
                ORDER BY count DESC, city ASC
                """
            )
            city_summary = [
                {
                    "city": r["city"],
                    "count": int(r["count"]),
                    "avg_temp": float(r["avg_temp"]) if r["avg_temp"] is not None else None,
                    "min_temp": float(r["min_temp"]) if r["min_temp"] is not None else None,
                    "max_temp": float(r["max_temp"]) if r["max_temp"] is not None else None,
                }
                for r in cur.fetchall()
            ]
            return {"total": total, "rows": rows, "city_summary": city_summary}

    data, err = _run_pg_query(query)
    if data is None:
        return {"connected": False, "error": err, "total": 0, "rows": [], "city_summary": []}
    return {"connected": True, "error": None, **data}


@app.get("/api/records/export")
def api_export_csv(city: str = Query(default="", max_length=64)) -> StreamingResponse:
    def query(conn: Any) -> list[dict[str, Any]]:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            if city.strip():
                cur.execute(
                    """
                    SELECT id, city, region, country, temperature, feelslike_c, humidity, wind_kph, condition, source, timestamp
                    FROM weather_data
                    WHERE LOWER(city) = LOWER(%s)
                    ORDER BY id DESC
                    """,
                    (city.strip(),),
                )
            else:
                cur.execute(
                    """
                    SELECT id, city, region, country, temperature, feelslike_c, humidity, wind_kph, condition, source, timestamp
                    FROM weather_data
                    ORDER BY id DESC
                    """
                )
            return [_serialize_row(r) for r in cur.fetchall()]

    rows, err = _run_pg_query(query)
    if rows is None:
        raise HTTPException(status_code=503, detail=f"PostgreSQL unavailable: {err}")

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        ["id", "city", "region", "country", "temperature_c", "feelslike_c", "humidity_pct", "wind_kph", "condition", "source", "timestamp"]
    )
    for r in rows:
        writer.writerow(
            [
                r["id"],
                r["city"],
                r["region"],
                r["country"],
                r["temperature"],
                r["feelslike_c"],
                r["humidity"],
                r["wind_kph"],
                r["condition"],
                r["source"],
                r["timestamp"],
            ]
        )
    buf.seek(0)
    filename = f"weather-ledger-{(city.strip().lower() or 'all')}.csv"
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.get("/api/kafka/messages")
def api_kafka_messages(
    limit: int = Query(default=40, ge=1, le=150),
    search: str = Query(default="", max_length=100),
) -> dict[str, Any]:
    return {
        "kafka": state.get_kafka_snapshot(),
        "messages": state.get_kafka_messages(limit=limit, search=search),
    }


def _publish_single_city(
    city: str,
    mode: str,
    temperature: Optional[float] = None,
    condition: Optional[str] = None,
    humidity: Optional[float] = None,
    wind_kph: Optional[float] = None,
) -> dict[str, Any]:
    req_one = PublishRequest(
        city=city,
        mode=mode,
        temperature=temperature,
        condition=condition,
        humidity=humidity,
        wind_kph=wind_kph,
    )
    if mode == "simulated":
        payload = _build_simulated_payload(req_one)
    else:
        payload = _fetch_live_payload(city)

    producer = get_producer()
    future = producer.send(KAFKA_TOPIC, value=payload)
    meta = future.get(timeout=6)
    producer.flush(timeout=4)
    with state.lock:
        state.manual_published_count += 1
    return {
        "topic": meta.topic,
        "partition": meta.partition,
        "offset": meta.offset,
        "mode": payload["_meta"]["mode"],
        "city": payload["location"]["name"],
        "temperature": payload["current"]["temp_c"],
        "condition": payload["current"]["condition"]["text"],
    }


@app.get("/api/cities")
def api_get_cities() -> dict[str, Any]:
    def query(conn: Any) -> list[dict[str, Any]]:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT tc.id, tc.name, tc.active, tc.created_at,
                       COUNT(wd.id) AS row_count,
                       MAX(wd.temperature) FILTER (WHERE wd.id = (
                           SELECT MAX(w2.id) FROM weather_data w2 WHERE LOWER(w2.city) = LOWER(tc.name)
                       )) AS latest_temp
                FROM tracked_cities tc
                LEFT JOIN weather_data wd ON LOWER(wd.city) = LOWER(tc.name)
                GROUP BY tc.id, tc.name, tc.active, tc.created_at
                ORDER BY tc.id ASC
                """
            )
            return [
                {
                    "id": int(r["id"]),
                    "name": r["name"],
                    "active": bool(r["active"]),
                    "row_count": int(r["row_count"] or 0),
                    "latest_temp": round(float(r["latest_temp"]), 1)
                    if r.get("latest_temp") is not None
                    else None,
                    "created_at": r["created_at"].isoformat()
                    if isinstance(r.get("created_at"), datetime)
                    else None,
                }
                for r in cur.fetchall()
            ]

    rows, err = _run_pg_query(query)
    if rows is None:
        raise HTTPException(status_code=503, detail=f"PostgreSQL unavailable: {err}")
    return {"cities": rows, "presets": list(CITY_PRESETS.keys())}


@app.post("/api/cities")
def api_add_city(req: CityCreateRequest) -> dict[str, Any]:
    raw_name = req.name.strip()
    if not raw_name:
        raise HTTPException(status_code=400, detail="City name cannot be empty.")

    # Validate / normalize city name via WeatherAPI when live mode is requested
    resolved_name = raw_name.title()
    published_info = None
    publish_error = None
    if req.publish_now:
        try:
            published_info = _publish_single_city(raw_name, req.mode)
            resolved_name = published_info["city"]
        except Exception as exc:
            if req.mode == "live":
                raise HTTPException(
                    status_code=400,
                    detail=f"Could not verify '{raw_name}' on WeatherAPI: {exc}. Check the spelling or switch to Simulated mode.",
                )
            publish_error = str(exc)

    def query(conn: Any) -> dict[str, Any]:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                "SELECT id, name, active, created_at FROM tracked_cities WHERE LOWER(name) = LOWER(%s)",
                (resolved_name,),
            )
            existing = cur.fetchone()
            if existing:
                cur.execute(
                    "UPDATE tracked_cities SET active = TRUE WHERE id = %s RETURNING id, name, active, created_at",
                    (existing["id"],),
                )
                row = cur.fetchone()
                conn.commit()
                created = False
            else:
                cur.execute(
                    "INSERT INTO tracked_cities (name, active) VALUES (%s, TRUE) RETURNING id, name, active, created_at",
                    (resolved_name,),
                )
                row = cur.fetchone()
                conn.commit()
                created = True
            return {
                "created": created,
                "city": {
                    "id": int(row["id"]),
                    "name": row["name"],
                    "active": bool(row["active"]),
                    "created_at": row["created_at"].isoformat()
                    if isinstance(row.get("created_at"), datetime)
                    else None,
                },
            }

    result, err = _run_pg_query(query)
    if result is None:
        raise HTTPException(status_code=503, detail=f"PostgreSQL unavailable: {err}")

    return {
        **result,
        "published": published_info,
        "publish_error": publish_error,
    }


@app.patch("/api/cities/{city_id}")
def api_toggle_city(city_id: int, req: CityUpdateRequest) -> dict[str, Any]:
    def query(conn: Any) -> Optional[dict[str, Any]]:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                "UPDATE tracked_cities SET active = %s WHERE id = %s RETURNING id, name, active, created_at",
                (req.active, city_id),
            )
            row = cur.fetchone()
            conn.commit()
            if not row:
                return None
            return {
                "id": int(row["id"]),
                "name": row["name"],
                "active": bool(row["active"]),
                "created_at": row["created_at"].isoformat()
                if isinstance(row.get("created_at"), datetime)
                else None,
            }

    row, err = _run_pg_query(query)
    if err is not None:
        raise HTTPException(status_code=503, detail=f"PostgreSQL unavailable: {err}")
    if row is None:
        raise HTTPException(status_code=404, detail="City not found.")
    return {"city": row}


@app.delete("/api/cities/{city_id}")
def api_delete_city(city_id: int) -> dict[str, Any]:
    def query(conn: Any) -> bool:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM tracked_cities WHERE id = %s", (city_id,))
            deleted = cur.rowcount > 0
            conn.commit()
            return deleted

    deleted, err = _run_pg_query(query)
    if err is not None:
        raise HTTPException(status_code=503, detail=f"PostgreSQL unavailable: {err}")
    if not deleted:
        raise HTTPException(status_code=404, detail="City not found.")
    return {"deleted": True, "id": city_id}


@app.post("/api/publish")
def api_publish(req: PublishRequest) -> dict[str, Any]:
    targets = [c.strip() for c in (req.cities or []) if c and c.strip()]
    if not targets:
        targets = [req.city.strip()]

    results: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    for city_name in targets:
        try:
            res = _publish_single_city(
                city_name,
                req.mode,
                temperature=req.temperature if len(targets) == 1 else None,
                condition=req.condition if len(targets) == 1 else None,
                humidity=req.humidity if len(targets) == 1 else None,
                wind_kph=req.wind_kph if len(targets) == 1 else None,
            )
            results.append(res)
        except Exception as exc:
            reset_producer()
            errors.append({"city": city_name, "error": str(exc)})

    if not results:
        first_err = errors[0]["error"] if errors else "Unknown error"
        raise HTTPException(
            status_code=502,
            detail=f"Failed to publish event: {first_err}",
        )

    first = results[0]
    return {
        "status": "published",
        "count": len(results),
        "results": results,
        "errors": errors,
        **first,
    }


@app.websocket("/ws/live")
async def ws_live(websocket: WebSocket) -> None:
    await websocket.accept()
    last_sent_seq = -1
    last_sent_total = -1
    last_heartbeat = 0.0
    try:
        while True:
            city = websocket.query_params.get("city", "").strip()
            try:
                limit = max(0, min(500, int(websocket.query_params.get("limit", "30"))))
            except ValueError:
                limit = 30

            now = time.monotonic()
            snapshot = await asyncio.to_thread(fetch_overview_data, limit, city)
            seq = snapshot["kafka"]["event_seq"]
            total = snapshot["postgres"]["total_records"]
            if seq != last_sent_seq or total != last_sent_total or (now - last_heartbeat) >= 2.5:
                await websocket.send_json({"type": "snapshot", "data": snapshot})
                last_sent_seq = seq
                last_sent_total = total
                last_heartbeat = now

            await asyncio.sleep(1.5)
    except WebSocketDisconnect:
        return
    except Exception:
        return
