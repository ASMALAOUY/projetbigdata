import streamlit as st
import pandas as pd
import json
import threading
import time
import io
from kafka import KafkaConsumer
from collections import Counter, deque
from datetime import datetime
import plotly.express as px
from wordcloud import WordCloud
import matplotlib.pyplot as plt
import matplotlib
matplotlib.use('Agg')

# ── Configuration ─────────────────────────────────────────────
st.set_page_config(page_title="🔥 Social Trends Monitor",
                   layout="wide", initial_sidebar_state="expanded")

st.markdown("""
<style>
    .main-header {
        background: linear-gradient(135deg, #1a1a2e, #16213e, #0f3460);
        padding: 20px; border-radius: 12px; margin-bottom: 20px;
        text-align: center; color: white;
    }
    .alerte-box {
        background: #ff4444; color: white;
        padding: 10px 15px; border-radius: 8px;
        margin: 5px 0; font-weight: bold;
    }
</style>
""", unsafe_allow_html=True)

st.markdown("""
<div class="main-header">
    <h1>🔥 Social Trends Monitor</h1>
    <p>Surveillance des tendances en temps réel — Kafka + Reddit</p>
</div>
""", unsafe_allow_html=True)

# ── Buffer partagé ─────────────────────────────────────────────
buffer    = deque(maxlen=1000)
alertes   = deque(maxlen=50)
connected = {"status": False}

# ── Kafka listener ─────────────────────────────────────────────
def kafka_listener():
    while True:
        try:
            consumer = KafkaConsumer(
                'social-structured',
                bootstrap_servers='localhost:9092',
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='latest',
                group_id='dashboard-v2'
            )
            connected["status"] = True
            for msg in consumer:
                data = msg.value
                buffer.append(data)
                kws = data.get("keywords", [])
                recent_kws = [kw for m in list(buffer)[-50:]
                              for kw in m.get("keywords", [])]
                freq = Counter(recent_kws)
                for kw in kws:
                    if freq.get(kw, 0) >= 8:
                        alertes.append({
                            "mot"  : kw,
                            "freq" : freq[kw],
                            "titre": data["title"][:60],
                            "heure": datetime.now().strftime("%H:%M:%S"),
                            "sub"  : data.get("subreddit", "?")
                        })
        except Exception as e:
            connected["status"] = False
            print(f"⚠️ Reconnexion dans 5s... ({e})")
            time.sleep(5)

if "kafka_started" not in st.session_state:
    st.session_state.kafka_started = True
    threading.Thread(target=kafka_listener, daemon=True).start()

# ── Sidebar ────────────────────────────────────────────────────
with st.sidebar:
    st.header("⚙️ Paramètres")
    rafraich = st.slider("Rafraîchissement (sec)", 2, 30, 5)
    nb_top   = st.slider("Nb de trending topics", 5, 20, 10)
    fenetre  = st.slider("Fenêtre d'analyse (msgs)", 50, 500, 100)
    st.divider()
    st.header("📡 Statut")
    # ✅ if/else classique (pas de ternaire sur une seule ligne)
    if connected["status"]:
        st.success("✅ Kafka connecté")
    else:
        st.error("❌ Kafka déconnecté")
    st.info(f"📨 {len(buffer)} messages en mémoire")
    st.divider()
    st.header("🚨 Alertes Récentes")
    if alertes:
        for a in list(alertes)[-5:]:
            st.markdown(f"""<div class="alerte-box">
                🚨 '{a['mot']}' × {a['freq']}<br>
                <small>{a['heure']} | r/{a['sub']}</small>
            </div>""", unsafe_allow_html=True)
    else:
        st.caption("Aucune alerte")

# ── Compteur pour keys uniques ─────────────────────────────────
if "rc" not in st.session_state:
    st.session_state.rc = 0

# ── Fonction WordCloud → image bytes (évite st.pyplot key issue) ──
def make_wordcloud_image(all_kw):
    """Génère le wordcloud et retourne les bytes PNG."""
    wc = WordCloud(width=600, height=350,
                   background_color="black",
                   colormap="Reds",
                   max_words=80).generate(" ".join(all_kw))
    fig, ax = plt.subplots(figsize=(8, 4))
    fig.patch.set_facecolor('black')
    ax.imshow(wc, interpolation='bilinear')
    ax.axis("off")
    buf = io.BytesIO()
    fig.savefig(buf, format='png', bbox_inches='tight',
                facecolor='black', dpi=100)
    plt.close(fig)
    buf.seek(0)
    return buf

# ── Dashboard principal ────────────────────────────────────────
placeholder = st.empty()

while True:
    st.session_state.rc += 1
    rc = st.session_state.rc

    with placeholder.container():
        if not buffer:
            st.info("⏳ En attente de données Kafka... Vérifie que producer.py et structurer.py tournent.")
            time.sleep(2)
            continue

        data_list = list(buffer)[-fenetre:]
        df = pd.DataFrame(data_list)
        df["timestamp"] = pd.to_datetime(df["timestamp"])
        all_kw = [kw for row in df["keywords"] for kw in row]

        # ── KPIs ───────────────────────────────────────────────
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("📨 Posts analysés", len(buffer))
        c2.metric("🔥 Fenêtre active",  len(data_list))
        c3.metric("📂 Subreddits",      df["subreddit"].nunique() if "subreddit" in df.columns else "—")
        c4.metric("🚨 Alertes",         len(alertes))
        c5.metric("🚀 Viralité max",    f"{df['viralite'].max():.1f}" if "viralite" in df.columns else "—")

        st.divider()

        tab1, tab2, tab3, tab4, tab5 = st.tabs([
            "🔥 Trending", "😊 Sentiment", "📈 Pics & Activité",
            "📊 Par Subreddit", "🗞️ Posts"
        ])

        # ── Tab 1 : Trending ───────────────────────────────────
        with tab1:
            col_a, col_b = st.columns(2)
            with col_a:
                st.subheader(f"🏆 Top {nb_top} Trending Topics")
                kw_df = pd.DataFrame(Counter(all_kw).most_common(nb_top),
                                     columns=["Mot-clé","Fréquence"])
                fig = px.bar(kw_df, x="Fréquence", y="Mot-clé",
                             orientation="h", color="Fréquence",
                             color_continuous_scale="Reds")
                fig.update_layout(yaxis=dict(autorange="reversed"), height=400)
                # ✅ width='stretch' remplace use_container_width=True
                st.plotly_chart(fig, width='stretch',
                                key=f"bar_trending_{rc}")

            with col_b:
                st.subheader("☁️ Word Cloud")
                if all_kw:
                    # ✅ st.image() à la place de st.pyplot() — pas de problème de key
                    img_buf = make_wordcloud_image(all_kw)
                    st.image(img_buf, use_container_width=True)

            if "bigrams" in df.columns:
                st.subheader("🔗 Bigrams (expressions fréquentes)")
                all_bg = [bg for row in df["bigrams"] for bg in row]
                top_bg = Counter(all_bg).most_common(8)
                if top_bg:
                    bg_df = pd.DataFrame(top_bg, columns=["Expression","Fréquence"])
                    fig_bg = px.bar(bg_df, x="Expression", y="Fréquence",
                                    color="Fréquence", color_continuous_scale="Blues")
                    st.plotly_chart(fig_bg, width='stretch',
                                    key=f"bar_bigrams_{rc}")

        # ── Tab 2 : Sentiment ──────────────────────────────────
        with tab2:
            if "sentiment" in df.columns:
                sent_df = pd.json_normalize(df["sentiment"])
                df_sent = pd.concat([df.reset_index(drop=True), sent_df], axis=1)
                col1, col2 = st.columns(2)

                with col1:
                    st.subheader("😊 Distribution du sentiment")
                    cnt = df_sent["label"].value_counts()
                    fig_pie = px.pie(
                        values=cnt.values, names=cnt.index, hole=0.4,
                        color=cnt.index,
                        color_discrete_map={"positif":"#00cc44",
                                            "negatif":"#ff3333",
                                            "neutre":"#aaaaaa"})
                    st.plotly_chart(fig_pie, width='stretch',
                                    key=f"pie_sentiment_{rc}")

                with col2:
                    st.subheader("📊 Score compound dans le temps")
                    df_t = df_sent.sort_values("timestamp").copy()
                    df_t["smooth"] = df_t["compound"].rolling(10, min_periods=1).mean()
                    fig_s = px.line(df_t, x="timestamp", y="smooth",
                                    color_discrete_sequence=["#ff6b35"],
                                    title="Sentiment moyen (lissé)")
                    fig_s.add_hline(y=0, line_dash="dash", line_color="gray")
                    fig_s.add_hrect(y0=0.05, y1=1,     fillcolor="green", opacity=0.05)
                    fig_s.add_hrect(y0=-1,   y1=-0.05, fillcolor="red",   opacity=0.05)
                    st.plotly_chart(fig_s, width='stretch',
                                    key=f"line_compound_{rc}")

                st.subheader("😊 Sentiment par subreddit")
                if "subreddit" in df_sent.columns:
                    ss = df_sent.groupby("subreddit")["compound"].mean().reset_index()
                    ss.columns = ["Subreddit","Sentiment moyen"]
                    fig_ss = px.bar(ss.sort_values("Sentiment moyen"),
                                    x="Subreddit", y="Sentiment moyen",
                                    color="Sentiment moyen",
                                    color_continuous_scale="RdYlGn")
                    fig_ss.add_hline(y=0, line_dash="dash")
                    st.plotly_chart(fig_ss, width='stretch',
                                    key=f"bar_sent_sub_{rc}")
            else:
                st.warning("⚠️ Données de sentiment non disponibles.")

        # ── Tab 3 : Pics & Activité ────────────────────────────
        with tab3:
            st.subheader("📈 Activité par minute")
            act = df.groupby(df["timestamp"].dt.floor("1min")).size().reset_index()
            act.columns = ["Minute","Nombre de posts"]
            fig_act = px.area(act, x="Minute", y="Nombre de posts",
                              color_discrete_sequence=["#ff6b35"])
            st.plotly_chart(fig_act, width='stretch',
                            key=f"area_activite_{rc}")

            st.subheader("🌡️ Heatmap des trending topics")
            df["periode"] = df["timestamp"].dt.floor("5min")
            top8 = [m for m, _ in Counter(all_kw).most_common(8)]
            heat_data = []
            for p_val, groupe in df.groupby("periode"):
                freq_p = Counter([kw for row in groupe["keywords"] for kw in row])
                for mot in top8:
                    heat_data.append({"Période": str(p_val)[-8:],
                                      "Mot-clé": mot,
                                      "Fréquence": freq_p.get(mot, 0)})
            if heat_data:
                hp = pd.DataFrame(heat_data).pivot(index="Mot-clé",
                                                   columns="Période",
                                                   values="Fréquence")
                fig_heat = px.imshow(hp, color_continuous_scale="Reds", aspect="auto")
                st.plotly_chart(fig_heat, width='stretch',
                                key=f"heatmap_{rc}")

            st.subheader("🚨 Alertes de pics")
            if alertes:
                st.dataframe(pd.DataFrame(list(alertes)),
                             use_container_width=True,
                             key=f"df_alertes_{rc}")
            else:
                st.info("Aucun pic détecté pour l'instant")

        # ── Tab 4 : Par Subreddit ──────────────────────────────
        with tab4:
            if "subreddit" in df.columns:
                col1, col2 = st.columns(2)
                with col1:
                    st.subheader("📊 Volume par subreddit")
                    sc = df["subreddit"].value_counts().reset_index()
                    sc.columns = ["Subreddit","Posts"]
                    fig_sc = px.pie(sc, values="Posts", names="Subreddit", hole=0.3,
                                    color_discrete_sequence=px.colors.qualitative.Set3)
                    st.plotly_chart(fig_sc, width='stretch',
                                    key=f"pie_subreddit_{rc}")

                with col2:
                    st.subheader("🚀 Viralité par subreddit")
                    if "viralite" in df.columns:
                        vs = df.groupby("subreddit")["viralite"].mean().reset_index()
                        vs.columns = ["Subreddit","Viralité moyenne"]
                        fig_vs = px.bar(vs, x="Subreddit", y="Viralité moyenne",
                                        color="Viralité moyenne",
                                        color_continuous_scale="Oranges")
                        st.plotly_chart(fig_vs, width='stretch',
                                        key=f"bar_viralite_{rc}")

                st.subheader("🔑 Top 5 mots-clés par subreddit")
                cols = st.columns(min(df["subreddit"].nunique(), 5))
                for i, (sub, grp) in enumerate(df.groupby("subreddit")):
                    if i >= 5: break
                    kws_s = [kw for row in grp["keywords"] for kw in row]
                    with cols[i]:
                        st.markdown(f"**r/{sub}**")
                        for mot, freq in Counter(kws_s).most_common(5):
                            st.write(f"• {mot} ({freq})")

        # ── Tab 5 : Posts ──────────────────────────────────────
        with tab5:
            st.subheader("🗞️ Posts les plus viraux")
            cols_show = [c for c in ["timestamp","subreddit","title",
                                      "score","num_comments","viralite","sentiment"]
                         if c in df.columns]
            df_d = df[cols_show].copy()
            if "sentiment" in df_d.columns:
                df_d["sentiment"] = df_d["sentiment"].apply(
                    lambda x: x.get("label","?") if isinstance(x, dict) else x)
            df_d = df_d.sort_values(
                "viralite" if "viralite" in df_d.columns else "score",
                ascending=False).head(20)
            st.dataframe(df_d, use_container_width=True, height=400,
                         key=f"df_posts_{rc}")
            st.download_button("⬇️ Exporter CSV",
                               df_d.to_csv(index=False),
                               file_name=f"trends_{datetime.now().strftime('%H%M%S')}.csv",
                               mime="text/csv",
                               key=f"download_{rc}")

    time.sleep(rafraich)