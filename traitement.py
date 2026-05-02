import json
import time
import statistics
from kafka import KafkaConsumer
from collections import Counter, deque
from datetime import datetime, timedelta
import pandas as pd

# ── Configuration ────────────────────────────────────────────
FENETRE_GLISSANTE = 100   # nb messages pour la fenêtre courante
SEUIL_ZSCORE     = 2.0    # Z-score > 2 = pic statistique
SEUIL_TENDANCE   = 3      # apparitions min pour être tendance
RAPPORT_INTERVAL = 10     # afficher rapport tous les N messages

# ── Kafka Consumer ───────────────────────────────────────────
consumer = KafkaConsumer(
    'social-structured',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='traitement-v2'
)

# ── Structures de données ────────────────────────────────────
tous_messages   = []                        # historique complet
fenetre         = deque(maxlen=FENETRE_GLISSANTE)  # fenêtre glissante
historique_freq = {}                        # fréquence historique par mot
alertes         = []                        # alertes de pics détectés

def zscore_detection(mot, freq_actuelle, historique):
    """
    Détection de pic par Z-score.
    Z = (valeur - moyenne) / écart-type
    Si Z > seuil → pic statistique détecté
    """
    if mot not in historique or len(historique[mot]) < 3:
        return 0.0
    vals = historique[mot]
    if len(vals) < 2:
        return 0.0
    moyenne = statistics.mean(vals)
    ecart   = statistics.stdev(vals)
    if ecart == 0:
        return 0.0
    return (freq_actuelle - moyenne) / ecart

def analyser_tendances_par_periode(messages, periode="1H"):
    """
    Analyse les tendances par période (heure/15min).
    Retourne les top mots-clés par tranche horaire.
    """
    if not messages:
        return {}
    df = pd.DataFrame(messages)
    df["ts"] = pd.to_datetime(df["timestamp"])
    df["periode"] = df["ts"].dt.floor(periode)
    
    resultats = {}
    for periode_val, groupe in df.groupby("periode"):
        all_kw = [kw for row in groupe["keywords"] for kw in row]
        top5 = Counter(all_kw).most_common(5)
        resultats[str(periode_val)] = top5
    return resultats

def calculer_velocite_tendance(mot, historique_freq):
    """
    Vélocité = taux de croissance du mot entre les 2 dernières fenêtres.
    Positif = en hausse, Négatif = en baisse
    """
    vals = historique_freq.get(mot, [])
    if len(vals) < 2:
        return 0.0
    recent  = vals[-1]
    ancien  = vals[-2]
    if ancien == 0:
        return 100.0 if recent > 0 else 0.0
    return round(((recent - ancien) / ancien) * 100, 1)

def afficher_rapport(n_message):
    """Affiche le rapport complet d'analyse."""
    if not fenetre:
        return

    print(f"\n{'═'*60}")
    print(f"  📊 RAPPORT #{n_message} — {datetime.now().strftime('%H:%M:%S')}")
    print(f"{'═'*60}")

    # ── 1. Trending Topics (fenêtre courante) ────────────────
    kw_fenetre = [kw for m in fenetre for kw in m.get("keywords",[])]
    top10 = Counter(kw_fenetre).most_common(10)

    print(f"\n  🔥 TOP 10 TRENDING (derniers {len(fenetre)} posts):")
    for i, (mot, freq) in enumerate(top10, 1):
        vel = calculer_velocite_tendance(mot, historique_freq)
        vel_str = f"(↑{vel}%)" if vel > 0 else f"(↓{abs(vel)}%)" if vel < 0 else "(→)"
        barre = "█" * min(freq, 20)
        print(f"    {i:2d}. {mot:20s} {barre} {freq:3d} {vel_str}")

    # ── 2. Détection de pics (Z-score) ───────────────────────
    print(f"\n  ⚠️  DÉTECTION DE PICS (Z-score > {SEUIL_ZSCORE}):")
    pics_detectes = []
    for mot, freq in top10:
        z = zscore_detection(mot, freq, historique_freq)
        if z > SEUIL_ZSCORE:
            pics_detectes.append((mot, freq, round(z, 2)))

    if pics_detectes:
        for mot, freq, z in pics_detectes:
            print(f"    🚨 '{mot}' → freq={freq}, Z={z} (PIC STATISTIQUE!)")
            alertes.append({
                "mot": mot, "freq": freq, "zscore": z,
                "heure": datetime.now().strftime("%H:%M:%S")
            })
    else:
        print(f"    ✅ Aucun pic anormal détecté")

    # ── 3. Analyse par subreddit ─────────────────────────────
    print(f"\n  📂 PAR CATÉGORIE:")
    df = pd.DataFrame(list(fenetre))
    if "category" in df.columns:
        for cat, groupe in df.groupby("category"):
            kws = [kw for row in groupe["keywords"] for kw in row]
            top3 = Counter(kws).most_common(3)
            mots = ", ".join([f"{m}({f})" for m,f in top3])
            print(f"    [{cat:10s}] → {mots}")

    # ── 4. Analyse du sentiment global ───────────────────────
    print(f"\n  😊 SENTIMENT GLOBAL:")
    sentiments = [m["sentiment"]["label"] for m in fenetre if "sentiment" in m]
    if sentiments:
        cnt = Counter(sentiments)
        total = len(sentiments)
        for label, count in cnt.most_common():
            pct = (count/total)*100
            icon = {"positif":"😊","negatif":"😠","neutre":"😐"}.get(label,"❓")
            barre = "█" * int(pct/5)
            print(f"    {icon} {label:8s} {barre} {pct:.1f}%")

    # ── 5. Analyse par période (dernière heure) ──────────────
    print(f"\n  📅 TENDANCES PAR PÉRIODE (15 min):")
    tendances = analyser_tendances_par_periode(tous_messages[-200:], "15min")
    for periode_str, top5 in list(tendances.items())[-3:]:
        mots = ", ".join([m for m,_ in top5[:3]])
        print(f"    {periode_str[-5:]} → {mots}")

    # ── 6. Posts viraux ──────────────────────────────────────
    print(f"\n  🚀 POSTS LES PLUS VIRAUX:")
    viraux = sorted(list(fenetre),
                    key=lambda x: x.get("viralite", 0), reverse=True)[:3]
    for post in viraux:
        print(f"    viral={post.get('viralite',0):5.1f} | "
              f"{post['title'][:55]}")

    # ── 7. Historique alertes ────────────────────────────────
    if alertes:
        print(f"\n  🔔 ALERTES RÉCENTES ({len(alertes)} total):")
        for a in alertes[-3:]:
            print(f"    [{a['heure']}] '{a['mot']}' Z={a['zscore']}")

    print(f"\n  📈 Total analysé: {len(tous_messages)} posts")
    print(f"{'═'*60}\n")


# ── Mise à jour de l'historique des fréquences ───────────────
def maj_historique(fenetre_actuelle):
    """Sauvegarde la fréquence actuelle dans l'historique."""
    kws = [kw for m in fenetre_actuelle for kw in m.get("keywords",[])]
    freq_actuelle = Counter(kws)
    for mot, freq in freq_actuelle.items():
        if mot not in historique_freq:
            historique_freq[mot] = []
        historique_freq[mot].append(freq)
        # Garder seulement les 20 dernières mesures
        if len(historique_freq[mot]) > 20:
            historique_freq[mot].pop(0)


# ── Boucle principale ────────────────────────────────────────
print("📊 Traitement AVANCÉ démarré")
print("   Algorithmes: Z-score | Vélocité | Sentiment | Viralité\n")

n = 0
for msg in consumer:
    data = msg.value
    tous_messages.append(data)
    fenetre.append(data)
    n += 1

    # Mise à jour historique toutes les 10 msgs
    if n % 10 == 0:
        maj_historique(fenetre)

    # Rapport tous les RAPPORT_INTERVAL messages
    if n % RAPPORT_INTERVAL == 0:
        afficher_rapport(n)