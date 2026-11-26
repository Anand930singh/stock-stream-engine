# Stock Stream Engine

A real-time market data platform. It ingests a high-volume stream of stock ticks, processes them in real time, and serves fast analytics through an API.

```
Tick Simulator → Kafka → Spark Structured Streaming → StarRocks
                                                   ↘ Redis → FastAPI → Clients
```

> Not financial advice or a trading system. This is a data engineering project.

## Status
🚧 Work in progress
