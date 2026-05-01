import requests
import time
import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

SUBREDDIT = "worldnews"
url = f"https://www.reddit.com/r/{SUBREDDIT}/new.json?limit=100"
headers = {"User-Agent": "BigDataProject/1.0"}

print(" Producer démarré — envoi vers topic 'social-raw'...")

while True:
    try:
        response = requests.get(url, headers=headers)
        posts = response.json()["data"]["children"]
        for post in posts:
            p = post["data"]
            message = {
                "title"       : p["title"],
                "score"       : p["score"],
                "num_comments": p["num_comments"],
                "timestamp"   : time.strftime("%Y-%m-%d %H:%M:%S")
            }
            producer.send("social-raw", value=message)
            print(f" Envoyé: {p['title'][:60]}")
        producer.flush()
    except Exception as e:
        print(f" Erreur: {e}")
    time.sleep(30)