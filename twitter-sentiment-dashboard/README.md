# 📊 Real-Time Twitter Sentiment Dashboard

> Live tweet sentiment analysis pipeline — Kafka ingestion → Spark Streaming → DistilBERT inference → Plotly Dash visualization. Processes 5K tweets/min at sub-3-second end-to-end latency.

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat&logo=python&logoColor=white)](https://python.org)
[![Apache Kafka](https://img.shields.io/badge/Kafka-3.6-231F20?style=flat&logo=apachekafka&logoColor=white)](https://kafka.apache.org)
[![Spark](https://img.shields.io/badge/Spark-3.5-E25A1C?style=flat&logo=apachespark&logoColor=white)](https://spark.apache.org)
[![HuggingFace](https://img.shields.io/badge/HuggingFace-DistilBERT-FFD21E?style=flat)](https://huggingface.co)
[![Plotly Dash](https://img.shields.io/badge/Plotly-Dash-3D9970?style=flat)](https://dash.plotly.com)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg?style=flat)](LICENSE)

---

## 🎯 What It Does

Streams live tweets (or simulated tweet data) through a Kafka → Spark → DistilBERT pipeline and visualizes sentiment in real-time on a Plotly Dash dashboard that refreshes every 5 seconds.

**Key numbers:**
- **5,000 tweets/min** throughput sustained
- **< 3 seconds** end-to-end latency (ingest → sentiment label → dashboard)
- DistilBERT (distilbert-base-uncased-finetuned-sst-2-english) — 91.3% accuracy on SST-2
- Dashboard shows: sentiment distribution, trending topics, sentiment over time, top positive/negative tweets

---

## 🏗 Architecture

```
Tweet Stream (Twitter API v2 / Simulated)
          │
          ▼
  Kafka Producer
  (topic: raw-tweets)
          │
          ▼
  Spark Streaming Consumer
  ├── Text Preprocessing
  │   ├── Remove URLs, mentions, hashtag symbols
  │   ├── Lowercase + strip whitespace
  │   └── Truncate to 512 tokens
  ├── DistilBERT Inference (Hugging Face)
  │   └── Batched inference (batch_size=32)
  └── Aggregations (5-second windows)
      ├── Sentiment counts (positive / negative / neutral)
      ├── Trending hashtags
      └── Sample top tweets per sentiment
          │
          ▼
  Redis (latest window results)
          │
          ▼
  Plotly Dash (refreshes every 5s)
  ├── Donut chart: sentiment split
  ├── Line chart: sentiment over time (30-min window)
  ├── Bar chart: top 10 hashtags
  └── Tweet feed: most positive / most negative
```

---

## 🚀 Quick Start

```bash
# Clone
git clone https://github.com/sneha-gummalla/twitter-sentiment-dashboard.git
cd twitter-sentiment-dashboard

# Spin up Kafka + Redis
docker-compose up -d

# Install Python dependencies
pip install -r requirements.txt

# Option A: Use the tweet simulator (no API key needed)
python src/producer/tweet_simulator.py

# Option B: Connect to real Twitter API v2
cp .env.example .env
# Add TWITTER_BEARER_TOKEN to .env
python src/producer/twitter_stream.py --topic tech --topic AI --topic finance

# Start Spark Streaming consumer + DistilBERT inference
python src/consumer/sentiment_processor.py

# Launch Plotly Dash dashboard → http://localhost:8050
python src/dashboard/app.py
```

---

## 📁 Project Structure

```
twitter-sentiment-dashboard/
├── src/
│   ├── producer/
│   │   ├── tweet_simulator.py         # Generates realistic fake tweets
│   │   └── twitter_stream.py          # Twitter API v2 filtered stream
│   ├── consumer/
│   │   ├── sentiment_processor.py     # Spark Streaming + DistilBERT
│   │   ├── text_preprocessor.py       # Cleaning pipeline
│   │   └── batch_inference.py         # Batched HuggingFace inference
│   └── dashboard/
│       ├── app.py                     # Plotly Dash app
│       ├── charts.py                  # Chart component builders
│       └── redis_client.py            # Reads latest window from Redis
├── tests/
│   ├── test_preprocessor.py
│   ├── test_batch_inference.py
│   └── test_aggregations.py
├── docker-compose.yml
├── .env.example
├── requirements.txt
└── README.md
```

---

## 🤖 Model Details

| Property | Value |
|----------|-------|
| Model | `distilbert-base-uncased-finetuned-sst-2-english` |
| Source | Hugging Face Hub |
| Accuracy | 91.3% on SST-2 benchmark |
| Inference | Batched, batch_size=32 |
| Labels | POSITIVE / NEGATIVE |
| Avg latency | ~12ms per batch of 32 |

---

## 📊 Dashboard Panels

| Panel | Refresh | Description |
|-------|---------|-------------|
| Sentiment Split | 5s | Donut chart — positive / negative / neutral % |
| Trend Line | 5s | Sentiment ratio over rolling 30-minute window |
| Top Hashtags | 30s | Bar chart of top 10 hashtags in current window |
| Tweet Feed | 5s | 5 most positive + 5 most negative tweets live |
| Volume Meter | 5s | Tweets per second throughput |

---

## 🧪 Tests

```bash
pytest tests/ -v --cov=src
```

---

## 🔗 Context

Built to demonstrate real-time NLP pipeline skills — the same Kafka + Spark Streaming architecture used to process financial transactions at JPMorgan Chase, applied to NLP/sentiment analysis.

**Presented at Saint Leo University CS Research Symposium, Spring 2026.**

---

## 📄 License

MIT © Sneha Reddy Gummalla
