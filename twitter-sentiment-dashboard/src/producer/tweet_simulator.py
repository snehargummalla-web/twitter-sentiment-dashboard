"""
tweet_simulator.py
Generates realistic fake tweets and publishes to Kafka.
No Twitter API key needed — great for local dev/testing.
"""
import json, time, random, uuid
from kafka import KafkaProducer
from config import KAFKA_BOOTSTRAP

POSITIVE_TEMPLATES = [
    "Just had an amazing experience with {topic}! Absolutely love it.",
    "Incredibly impressed by the latest developments in {topic}. The future is bright!",
    "{topic} is absolutely crushing it today. Super bullish.",
    "This {topic} update is a game changer. Well done team!",
]
NEGATIVE_TEMPLATES = [
    "Really frustrated with {topic} right now. Total disappointment.",
    "Why is {topic} still broken? This is unacceptable.",
    "Cannot believe how badly {topic} handled this situation.",
    "Losing faith in {topic} after today. Very disappointed.",
]
TOPICS = ["AI", "Python", "crypto", "cloud computing", "machine learning",
          "startups", "software engineering", "data science", "fintech", "AWS"]

def generate_tweet() -> dict:
    topic     = random.choice(TOPICS)
    is_pos    = random.random() > 0.35
    template  = random.choice(POSITIVE_TEMPLATES if is_pos else NEGATIVE_TEMPLATES)
    return {
        "tweet_id"   : str(uuid.uuid4()),
        "text"       : template.format(topic=topic),
        "username"   : f"user_{random.randint(1000,9999)}",
        "created_at" : int(time.time() * 1000),
        "hashtags"   : json.dumps([topic.replace(" ",""), "tech"]),
    }

def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        batch_size=16384, linger_ms=10,
    )
    print("Tweet simulator running → topic: raw-tweets  (Ctrl+C to stop)")
    count = 0
    while True:
        for _ in range(83):   # ~5K/min at 1 batch/sec
            producer.send("raw-tweets", value=generate_tweet())
            count += 1
        producer.flush()
        if count % 1000 == 0:
            print(f"Sent {count} tweets")
        time.sleep(1)

if __name__ == "__main__":
    main()
