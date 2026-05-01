import streamlit as st
import pandas as pd
import json
import threading
from kafka import KafkaConsumer
from collections import Counter

st.set_page_config(page_title="📊 Social Trends", layout="wide")
st.title("📊 Surveillance des Tendances — Réseaux Sociaux")

# Buffer partagé
buffer = []

def kafka_listener():
    consumer = KafkaConsumer(
        'social-structured',
        bootstrap_servers='localhost:9092',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='latest',
        group_id='dashboard-group'
    )
    for msg in consumer:
        buffer.append(msg.value)
        if len(buffer) > 500:
            buffer.pop(0)

# Démarrer le consumer en arrière-plan
t = threading.Thread(target=kafka_listener, daemon=True)
t.start()

placeholder = st.empty()

import time
while True:
    with placeholder.container():
        if not buffer:
            st.info("⏳ En attente de données Kafka...")
        else:
            df = pd.DataFrame(buffer)

            # Métriques
            col1, col2, col3 = st.columns(3)
            col1.metric("📨 Messages reçus", len(buffer))
            col2.metric("🔥 Score max",       int(df["score"].max()))
            col3.metric("💬 Commentaires max",int(df["num_comments"].max()))

            # Top 10 mots-clés
            all_kw = [kw for row in df["keywords"] for kw in row]
            top10  = Counter(all_kw).most_common(10)
            kw_df  = pd.DataFrame(top10, columns=["Mot-clé", "Fréquence"])

            st.subheader("🏆 Top 10 Trending Topics")
            st.bar_chart(kw_df.set_index("Mot-clé"))

            # Activité dans le temps
            df["timestamp"] = pd.to_datetime(df["timestamp"])
            st.subheader("📈 Pics d'activité")
            activite = df.groupby(
                df["timestamp"].dt.floor("1min")
            ).size()
            st.line_chart(activite)

            # Derniers posts
            st.subheader("🗞️ Derniers posts")
            st.dataframe(
                df[["timestamp","title","score","num_comments"]]
                .tail(10)
                .sort_values("timestamp", ascending=False)
            )
    time.sleep(5)