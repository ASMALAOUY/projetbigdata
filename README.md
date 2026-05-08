# Real-Time Reddit Data Analysis using Kafka

## 📌 Description
Ce projet permet de simuler une architecture Big Data en temps réel en utilisant **Apache Kafka**, **Python**, et **Streamlit** pour collecter, traiter et visualiser des données Reddit en quasi temps réel.



---

## 🏗 Architecture du projet

``` id="m4u2h6"
API Reddit
   ↓
[Kafka Producer] → Topic: "social-raw"
   ↓
[Kafka Consumer + Structuration] → Topic: "social-structured"
   ↓
[Spark Structured Streaming ← Kafka] → Trending / Pics / Périodes
   ↓
[Streamlit] → Dashboard temps réel
```


## demo :


https://github.com/user-attachments/assets/85d44af5-3bb9-4eac-95e1-66251df6f88c



## 👤 Auteur

* **École Normale Supérieure de Marrakech**
  
* **Réalisé par :** Asma Laouy ,Salma Laouy ,Salma Lakhal
  
* **Filière  :** CLE_INFO_S5
