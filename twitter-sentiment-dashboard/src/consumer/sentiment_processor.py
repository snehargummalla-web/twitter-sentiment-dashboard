"""
sentiment_processor.py
Spark Structured Streaming consumer that reads tweets from Kafka,
runs batched DistilBERT inference, and writes results to Redis.
Target: 5K tweets/min at < 3s end-to-end latency.
"""

import json
import logging
import time
from typing import Iterator

import redis
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, pandas_udf, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, FloatType
)
from transformers import pipeline as hf_pipeline

from text_preprocessor import preprocess_tweet
from config import KAFKA_BOOTSTRAP, REDIS_HOST, REDIS_PORT

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

TWEET_SCHEMA = StructType([
    StructField("tweet_id",   StringType()),
    StructField("text",       StringType()),
    StructField("username",   StringType()),
    StructField("created_at", LongType()),
    StructField("hashtags",   StringType()),  # JSON array as string
])

# ── DistilBERT model — loaded once per executor ─────────────────────────────
_MODEL = None

def get_model():
    """Lazy-load model — loaded once per Spark executor (not per batch)."""
    global _MODEL
    if _MODEL is None:
        logger.info("Loading DistilBERT sentiment model...")
        _MODEL = hf_pipeline(
            "sentiment-analysis",
            model="distilbert-base-uncased-finetuned-sst-2-english",
            device=-1,          # CPU; change to 0 for GPU
            batch_size=32,
            truncation=True,
            max_length=512,
        )
        logger.info("DistilBERT loaded")
    return _MODEL


@pandas_udf("struct<label:string, score:float>")
def predict_sentiment(texts: pd.Series) -> pd.DataFrame:
    """
    Pandas UDF for batched DistilBERT inference.
    Runs on each Spark executor — model loaded once per executor.
    """
    model    = get_model()
    cleaned  = texts.apply(preprocess_tweet).tolist()
    results  = model(cleaned)

    labels = [r["label"].lower() for r in results]
    scores = [float(r["score"]) for r in results]
    return pd.DataFrame({"label": labels, "score": scores})


def write_to_redis(batch_df, batch_id: int):
    """Write aggregated batch results to Redis for dashboard consumption."""
    if batch_df.isEmpty():
        return

    pdf = batch_df.toPandas()
    total     = len(pdf)
    positive  = (pdf["sentiment_label"] == "positive").sum()
    negative  = (pdf["sentiment_label"] == "negative").sum()

    # Extract hashtags
    all_tags = []
    for tags_str in pdf["hashtags"].dropna():
        try:
            all_tags.extend(json.loads(tags_str))
        except (json.JSONDecodeError, TypeError):
            pass

    from collections import Counter
    top_tags = Counter(all_tags).most_common(10)

    # Top tweets
    top_positive = (
        pdf[pdf["sentiment_label"] == "positive"]
        .nlargest(5, "sentiment_score")[["text", "username", "sentiment_score"]]
        .to_dict("records")
    )
    top_negative = (
        pdf[pdf["sentiment_label"] == "negative"]
        .nlargest(5, "sentiment_score")[["text", "username", "sentiment_score"]]
        .to_dict("records")
    )

    payload = {
        "batch_id"     : batch_id,
        "timestamp"    : int(time.time()),
        "total"        : total,
        "positive"     : int(positive),
        "negative"     : int(negative),
        "neutral"      : int(total - positive - negative),
        "positive_pct" : round(100 * positive / max(total, 1), 1),
        "top_hashtags" : top_tags,
        "top_positive" : top_positive,
        "top_negative" : top_negative,
    }

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    r.set("dashboard:latest", json.dumps(payload))
    r.lpush("dashboard:history", json.dumps({
        "timestamp"    : payload["timestamp"],
        "positive_pct" : payload["positive_pct"],
        "total"        : total,
    }))
    r.ltrim("dashboard:history", 0, 359)   # keep 30 min at 5s intervals

    logger.info(
        "Batch %d | %d tweets | pos=%.1f%% neg=%.1f%% | top tag: %s",
        batch_id, total,
        payload["positive_pct"],
        round(100 * negative / max(total, 1), 1),
        top_tags[0][0] if top_tags else "—"
    )


def main():
    spark = (
        SparkSession.builder
        .appName("TwitterSentimentDashboard")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "raw-tweets")
        .option("startingOffsets", "latest")
        .load()
    )

    tweets = (
        raw
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), TWEET_SCHEMA).alias("t"))
        .select("t.*")
        .withColumn("processed_at", current_timestamp())
    )

    # Apply DistilBERT sentiment UDF
    with_sentiment = (
        tweets
        .withColumn("sentiment", predict_sentiment(col("text")))
        .withColumn("sentiment_label", col("sentiment.label"))
        .withColumn("sentiment_score", col("sentiment.score"))
        .drop("sentiment")
    )

    query = (
        with_sentiment.writeStream
        .foreachBatch(write_to_redis)
        .option("checkpointLocation", "/tmp/checkpoint/sentiment")
        .trigger(processingTime="5 seconds")
        .start()
    )

    logger.info("Sentiment processor running — consuming raw-tweets")
    query.awaitTermination()


if __name__ == "__main__":
    main()
