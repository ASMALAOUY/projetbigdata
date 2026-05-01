import json
from kafka import KafkaConsumer
from collections import Counter
import pandas as pd

# Buffer des messages reçus
messages = []

consumer = KafkaConsumer(
    'social-structured',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='traitement-group'
)

print("📊 Traitement en cours...\n")

for msg in consumer:
    data = msg.value
    messages.append(data)

    # ── 1. Trending Topics (comptage mots-clés) ──────────
    all_kw = [kw for m in messages for kw in m["keywords"]]
    top10  = Counter(all_kw).most_common(10)
    print("🔥 TOP 10 TRENDING:")
    for mot, freq in top10:
        print(f"   {mot:20s} → {freq} fois")

    # ── 2. Détection de pic (seuil = 5 fois en 1 min) ────
    recent = [m for m in messages[-50:]]  # 50 derniers msgs
    recent_kw = [kw for m in recent for kw in m["keywords"]]
    pics = {k: v for k, v in Counter(recent_kw).items() if v >= 5}
    if pics:
        print(f"\n  PIC DÉTECTÉ: {pics}")

    # ── 3. Analyse par période ────────────────────────────
    df = pd.DataFrame(messages)
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["heure"]     = df["timestamp"].dt.floor("H")
    print(f"\n📅 Messages par heure:")
    print(df.groupby("heure").size().to_string())
    print("-" * 50)