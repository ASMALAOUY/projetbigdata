import requests
import time
import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    compression_type='gzip',         # compression des messages
    retries=5,                        # retry automatique
    acks='all'                        # garantie de livraison
)

# ── Sources multiples ────────────────────────────────────────
SOURCES = [
    {"subreddit": "worldnews",   "category": "news"},
    {"subreddit": "technology",  "category": "tech"},
    {"subreddit": "politics",    "category": "politics"},
    {"subreddit": "science",     "category": "science"},
    {"subreddit": "business",    "category": "business"},
]

HEADERS = {"User-Agent": "BigDataProject-Advanced/2.0"}

def fetch_subreddit(subreddit, category):
    """Récupère les posts d'un subreddit avec gestion d'erreurs."""
    url = f"https://www.reddit.com/r/{subreddit}/new.json?limit=50"
    try:
        r = requests.get(url, headers=HEADERS, timeout=10)
        r.raise_for_status()
        posts = r.json()["data"]["children"]
        count = 0
        for post in posts:
            p = post["data"]
            # Filtrer les posts trop vieux (> 1 heure)
            age_minutes = (time.time() - p["created_utc"]) / 60
            if age_minutes > 60:
                continue
            message = {
                # Données de base
                "id"          : p["id"],
                "title"       : p["title"],
                "score"       : p["score"],
                "num_comments": p["num_comments"],
                "upvote_ratio": p.get("upvote_ratio", 0),
                # Métadonnées enrichies
                "subreddit"   : subreddit,
                "category"    : category,
                "author"      : str(p.get("author", "unknown")),
                "url"         : p.get("url", ""),
                "age_minutes" : round(age_minutes, 1),
                "is_nsfw"     : p.get("over_18", False),
                # Horodatage
                "timestamp"   : time.strftime("%Y-%m-%d %H:%M:%S"),
                "unix_ts"     : int(time.time()),
            }
            producer.send("social-raw", value=message,
                          key=subreddit.encode())   # partitionnement par subreddit
            count += 1
        return count
    except requests.exceptions.Timeout:
        print(f"  ⏱️  Timeout sur r/{subreddit}")
        return 0
    except Exception as e:
        print(f"  ❌ Erreur r/{subreddit}: {e}")
        return 0

# ── Boucle principale ────────────────────────────────────────
print("🚀 Producer AVANCÉ démarré")
print(f"   Sources : {[s['subreddit'] for s in SOURCES]}")
print(f"   Topic   : social-raw\n")

cycle = 0
while True:
    cycle += 1
    print(f"\n{'='*50}")
    print(f"  Cycle #{cycle} — {time.strftime('%H:%M:%S')}")
    print(f"{'='*50}")

    total = 0
    for source in SOURCES:
        count = fetch_subreddit(source["subreddit"], source["category"])
        total += count
        print(f"  ✅ r/{source['subreddit']:15s} → {count} posts envoyés")

    producer.flush()
    print(f"\n  📨 Total ce cycle : {total} messages")
    print(f"  ⏳ Prochain cycle dans 30 secondes...")
    time.sleep(30)