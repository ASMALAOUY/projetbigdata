import re
import json
from kafka import KafkaConsumer, KafkaProducer
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

# ── NLP Setup ────────────────────────────────────────────────
analyzer = SentimentIntensityAnalyzer()

STOPWORDS = {
    "the","a","an","is","in","it","of","and","to","for","that",
    "this","was","are","with","has","have","from","says","after",
    "over","will","been","its","not","but","they","their","about",
    "into","also","more","just","than","when","what","who","which",
    "would","could","should","been","being","were","those","these",
    "then","there","here","some","such","only","very","much","new",
    "one","two","three","can","may","does","said","had","him","her"
}

def nettoyer_texte(text):
    """Nettoyage avancé du texte."""
    text = text.lower()
    # Supprimer URLs
    text = re.sub(r'http\S+|www\S+', '', text)
    # Garder lettres, chiffres, espaces
    text = re.sub(r'[^a-z0-9\s]', ' ', text)
    # Supprimer espaces multiples
    text = re.sub(r'\s+', ' ', text).strip()
    return text

def extraire_unigrams(mots):
    """Mots simples filtrés."""
    return [m for m in mots if m not in STOPWORDS and len(m) > 3]

def extraire_bigrams(mots):
    """Paires de mots consécutifs (ex: 'climate change', 'joe biden')."""
    filtered = [m for m in mots if m not in STOPWORDS and len(m) > 2]
    return [f"{filtered[i]}_{filtered[i+1]}"
            for i in range(len(filtered)-1)]

def analyser_sentiment(text):
    """
    Analyse de sentiment VADER (adapté aux réseaux sociaux).
    Retourne: compound [-1, +1], label positif/négatif/neutre
    """
    scores = analyzer.polarity_scores(text)
    compound = scores["compound"]
    if compound >= 0.05:
        label = "positif"
    elif compound <= -0.05:
        label = "negatif"
    else:
        label = "neutre"
    return {
        "compound" : round(compound, 3),
        "positive" : round(scores["pos"], 3),
        "negative" : round(scores["neg"], 3),
        "neutral"  : round(scores["neu"], 3),
        "label"    : label
    }

def calculer_viralite(score, num_comments, upvote_ratio, age_minutes):
    """
    Score de viralité personnalisé [0-100].
    Pénalise les vieux posts, booste les très commentés.
    """
    if age_minutes <= 0:
        age_minutes = 1
    # Plus le post est récent et populaire, plus le score est élevé
    viralite = (score * upvote_ratio + num_comments * 2) / age_minutes
    return round(min(viralite, 100), 2)

def detecter_langue(text):
    """Détection simple de la langue (anglais vs autre)."""
    english_words = {"the","is","are","was","were","this","that","with","from"}
    words = set(text.lower().split())
    overlap = len(words & english_words)
    return "en" if overlap >= 1 else "other"

# ── Kafka Setup ──────────────────────────────────────────────
consumer = KafkaConsumer(
    'social-raw',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='structuration-v2',
    max_poll_records=100,
    fetch_max_bytes=5 * 1024 * 1024
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    compression_type='gzip'
)

print("⚙️  Structureur AVANCÉ démarré")
print("   Fonctionnalités: Sentiment VADER | Bigrams | Viralité | Langue\n")

compteur = 0
for msg in consumer:
    raw = msg.value
    titre = raw.get("title", "")

    # 1. Nettoyage
    titre_propre = nettoyer_texte(titre)
    mots = titre_propre.split()

    # 2. Extraction de features NLP
    unigrams = extraire_unigrams(mots)
    bigrams  = extraire_bigrams(mots)
    keywords = unigrams + bigrams    # combiner les deux

    # 3. Sentiment
    sentiment = analyser_sentiment(titre)

    # 4. Score de viralité
    viralite = calculer_viralite(
        raw.get("score", 0),
        raw.get("num_comments", 0),
        raw.get("upvote_ratio", 0.5),
        raw.get("age_minutes", 30)
    )

    # 5. Langue
    langue = detecter_langue(titre)

    # Message structuré enrichi
    structured = {
        # Original
        "id"           : raw.get("id", ""),
        "title"        : titre,
        "title_clean"  : titre_propre,
        "score"        : raw.get("score", 0),
        "num_comments" : raw.get("num_comments", 0),
        "upvote_ratio" : raw.get("upvote_ratio", 0),
        "subreddit"    : raw.get("subreddit", ""),
        "category"     : raw.get("category", ""),
        "timestamp"    : raw.get("timestamp", ""),
        "unix_ts"      : raw.get("unix_ts", 0),
        # NLP enrichi
        "keywords"     : keywords,
        "unigrams"     : unigrams,
        "bigrams"      : bigrams,
        "keyword_count": len(keywords),
        # Sentiment
        "sentiment"    : sentiment,
        # Métriques
        "viralite"     : viralite,
        "langue"       : langue,
    }

    producer.send("social-structured", value=structured,
                  key=raw.get("subreddit","").encode())

    compteur += 1
    sent_icon = {"positif":"😊","negatif":"😠","neutre":"😐"}
    icon = sent_icon.get(sentiment["label"], "❓")
    print(f"[{compteur:04d}] {icon} [{raw.get('subreddit','?'):12s}] "
          f"viral={viralite:5.1f} | {titre[:50]}")