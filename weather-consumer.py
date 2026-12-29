import json
import os
import time

import psycopg2
from kafka import KafkaConsumer

try:
    from kafka.errors import NoBrokersAvailable
except ImportError:
    from kafka.errors import BrokerNotAvailableError as NoBrokersAvailable

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "weather")
KAFKA_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "weather-group")

PG_DB = os.getenv("POSTGRES_DB", "weatherdb")
PG_USER = os.getenv("POSTGRES_USER", "user")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "password")
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")

# Connect to Kafka consumer with retry
while True:
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[s.strip() for s in KAFKA_BOOTSTRAP.split(",") if s.strip()],
            value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            group_id=KAFKA_GROUP,
        )
        print(f"Consumer connected to Kafka ({KAFKA_TOPIC} / group: {KAFKA_GROUP})")
        break
    except NoBrokersAvailable:
        print("Kafka not ready, retrying in 5 seconds...")
        time.sleep(5)

# Connect to PostgreSQL with retry
while True:
    try:
        conn = psycopg2.connect(
            dbname=PG_DB,
            user=PG_USER,
            host=PG_HOST,
            password=PG_PASSWORD,
            port=PG_PORT,
        )
        cur = conn.cursor()
        print(f"Connected to PostgreSQL at {PG_HOST}:{PG_PORT}/{PG_DB}")
        break
    except Exception as exc:
        print(f"Postgres not ready, retrying in 5 seconds... {exc}")
        time.sleep(5)

# Ensure table and extended telemetry columns exist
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
conn.commit()

for message in consumer:
    weather = message.value
    try:
        location = weather.get("location", {})
        current = weather.get("current", {})
        meta = weather.get("_meta", {})

        city = location.get("name")
        region = location.get("region") or ""
        country = location.get("country") or ""
        temp = current.get("temp_c")
        feelslike = current.get("feelslike_c")
        humidity = current.get("humidity")
        wind_kph = current.get("wind_kph")
        condition = current.get("condition", {}).get("text", "Unknown")
        source = meta.get("mode", "live")

        if city is None or temp is None:
            print(f"Skipping malformed message at offset {message.offset}")
            continue

        cur.execute(
            """
            INSERT INTO weather_data
                (city, temperature, condition, humidity, wind_kph, feelslike_c, region, country, source)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (city, temp, condition, humidity, wind_kph, feelslike, region, country, source),
        )
        conn.commit()
        print(f"Inserted [offset {message.offset}]: {city}, {temp} C, {condition} ({source})")
    except Exception as exc:
        conn.rollback()
        print(f"Insert error: {exc}")
