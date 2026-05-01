import re
import json
from kafka import KafkaConsumer, KafkaProducer

STOPWORDS = {"the","a","is","in","it","of","and","to","for",
             "that","this","was","are","with","has","have","from",
             "says","after","over","will","been","its","not"}

def extraire_mots_cles(text):
    text = text.lower()
    text = re.sub(r'[^a-z\s]', '', text)
    mots = text.split()
    return [m for m in mots if m not in STOPWORDS and len(m) > 3]

consumer = KafkaConsumer(
    'social-raw',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='structuration-group'
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("⚙️  Structuration en cours...")

for msg in consumer:
    raw = msg.value
    keywords = extraire_mots_cles(raw["title"])
    structured = {
        "timestamp"   : raw["timestamp"],
        "title"       : raw["title"],
        "keywords"    : keywords,
        "score"       : raw["score"],
        "num_comments": raw["num_comments"]
    }
    producer.send("social-structured", value=structured)
    print(f" Structuré → {keywords[:5]}")