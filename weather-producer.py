import json
import os
import re
import time
from datetime import datetime, timezone

import psycopg2
import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

try:
    from kafka.errors import NoBrokersAvailable
except ImportError:
    from kafka.errors import BrokerNotAvailableError as NoBrokersAvailable

API_KEY = os.getenv("WEATHER_API_KEY", "").strip()
if API_KEY.lower() in {"your_weatherapi_key_here", "replace_me", "changeme"}:
    API_KEY = ""
DEFAULT_CITY = os.getenv("WEATHER_CITY", "SALEM").strip() or "SALEM"
FETCH_INTERVAL = int(os.getenv("FETCH_INTERVAL_SECONDS", "10"))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "weather")

PG_DB = os.getenv("POSTGRES_DB", "weatherdb")
PG_USER = os.getenv("POSTGRES_USER", "user")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "password")
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")


def get_active_cities() -> list[str]:
    """Load active tracked cities from PostgreSQL; fall back to DEFAULT_CITY if unavailable."""
    conn = None
    try:
        conn = psycopg2.connect(
            dbname=PG_DB,
            user=PG_USER,
            password=PG_PASSWORD,
            host=PG_HOST,
            port=PG_PORT,
            connect_timeout=3,
        )
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT name
                FROM tracked_cities
                WHERE active = TRUE
                ORDER BY id ASC
                """
            )
            rows = [r[0].strip() for r in cur.fetchall() if r[0] and r[0].strip()]
            if rows:
                return rows
    except Exception:
        pass
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    return [DEFAULT_CITY]


while True:
    try:
        producer = KafkaProducer(
            bootstrap_servers=[s.strip() for s in KAFKA_BOOTSTRAP.split(",") if s.strip()],
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        print(f"Producer connected to Kafka at {KAFKA_BOOTSTRAP} (topic: {KAFKA_TOPIC})")
        break
    except NoBrokersAvailable:
        print("Kafka not ready for producer, retrying in 5 seconds...")
        time.sleep(5)

while True:
    cities = get_active_cities()
    if not API_KEY:
        print("WEATHER_API_KEY is not set; skipping fetch.")
        time.sleep(FETCH_INTERVAL)
        continue

    for city in cities:
        try:
            url = f"http://api.weatherapi.com/v1/current.json?key={API_KEY}&q={city}&aqi=no"
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            data = response.json()
            if "error" in data:
                raise ValueError(data["error"].get("message", "WeatherAPI returned an error"))

            data["_meta"] = {
                "source": "producer",
                "mode": "live",
                "published_at": datetime.now(timezone.utc).isoformat(),
            }
            producer.send(KAFKA_TOPIC, value=data)
            producer.flush()
            loc = data.get("location", {}).get("name", city)
            temp = data.get("current", {}).get("temp_c")
            cond = data.get("current", {}).get("condition", {}).get("text", "")
            print(f"Sent weather event: {loc} | {temp} C | {cond}")
        except Exception as exc:
            safe_msg = re.sub(r"([?&]key=)[^&\s'\"]+", r"\1***", str(exc), flags=re.IGNORECASE)
            if API_KEY:
                safe_msg = safe_msg.replace(API_KEY, "***")
            print(f"Producer error for '{city}': {safe_msg}")
        if len(cities) > 1:
            time.sleep(0.4)

    time.sleep(FETCH_INTERVAL)
