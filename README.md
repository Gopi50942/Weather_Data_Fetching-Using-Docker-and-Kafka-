# Real-Time Weather Streaming Pipeline (Docker + Kafka + PostgreSQL)

A containerized, real-time weather data pipeline powered by **Apache Kafka**, **PostgreSQL**, **FastAPI**, and **Docker Compose**, with a live telemetry dashboard and dynamic multi-city streaming.

## Architecture

```mermaid
flowchart LR
    A[WeatherAPI] --> B[Producer Service]
    B --> C["Apache Kafka<br/>(topic: weather)"]
    C --> D["Consumer Service<br/>(weather-group)"]
    D --> E["PostgreSQL<br/>(weather_data, tracked_cities)"]
    C -.-> F["FastAPI Live Dashboard<br/>(:8085)"]
    E -.-> F
    C -.-> G["Kafka UI<br/>(:8080)"]
```

## Features

- **Live Telemetry Dashboard (`http://localhost:8085`)**
  - Clean editorial light theme + Slate Night dark mode toggle.
  - Real-time KPI cards, 5-node pipeline topology, retina Canvas temperature chart (`15 / 30 / 100 / All`), and condition breakdown.
  - **Dynamic Multi-City Streaming**: Add custom or comma-separated cities from the UI, pause/resume per city, fetch on demand, and persist tracked cities in PostgreSQL.
  - **Kafka Stream Inspector**: Live read-only message feed with search, pause/resume, and expandable syntax-highlighted JSON payloads (zero impact on `weather-group` offsets).
  - **Database Ledger**: Per-city summaries, search, sorting, pagination, and CSV export.
  - **Simulated Event Mode**: Offline demo fallback when API/Wi-Fi is unavailable.
- **Kafka Admin Console (`http://localhost:8080`)**: Brokers, topics, partitions, messages, and consumer group lag via `provectuslabs/kafka-ui`.

## Quick Start

1. Create your `.env` file from the template:
   ```powershell
   Copy-Item .env.example .env
   ```
   Set `WEATHER_API_KEY` inside `.env` (free key at [weatherapi.com](https://www.weatherapi.com/)).

2. Start all services:
   ```powershell
   docker compose up -d --build
   ```

3. Open in browser (wait ~15 seconds for Kafka & PostgreSQL to initialize):
   - **Dashboard**: `http://localhost:8085`
   - **Kafka UI**: `http://localhost:8080`

## Security

All API keys and environment settings live in `.env` (ignored via `.gitignore`). Never commit real secrets.
