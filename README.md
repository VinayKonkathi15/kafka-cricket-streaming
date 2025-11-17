# 🏏 Real-Time Cricket Match Data Streaming using Apache Kafka & MongoDB

This project demonstrates a **real-time data pipeline** using  
**Apache Kafka (Multi-Broker Cluster), Python Producers, Python Consumers, and MongoDB**  
to fetch, process, and store **live cricket match results** from an external API.

---

## 📌 **Project Overview**

### 🔹 **1. Data Source**
We fetch cricket match data from the CricAPI endpoint:

```
https://api.cricapi.com/v1/matches
```

Only **completed matches** (`matchEnded == true`) are processed.

---

### 🔹 **2. Kafka Producer**
A Python producer (`producer_cricket.py`) runs every **2 minutes**:

- Calls the cricket API  
- Filters **completed** matches  
- Classifies matches into topics based on type:
  - `t20_results`
  - `odi_results`
  - `test_results`
  - `others_results`
- Publishes structured JSON messages to Kafka

---

### 🔹 **3. Kafka Consumer**
A Python consumer (`consumers.py`) listens to all four topics:

- Reads data from Kafka
- Attaches Kafka metadata (topic, partition, offset, timestamp)
- Inserts documents into MongoDB
- Avoids duplicates using `_id = match_id`

Database used:  
```
cricket_data
```

Each Kafka topic is stored as a separate MongoDB collection.

---

### 🔹 **4. Data Storage**
MongoDB is used as a persistent storage backend.

Collections created:

- `t20_results`
- `odi_results`
- `test_results`
- `others_results`

Indexes created:

```
id                               (non-unique)
_kafka_metadata.timestamp        (for sorting)
_id = match_id                   (unique – prevents duplicates)
```

---

## 🏗 **Architecture Diagram**

```
      Cricket API
          |
          v
   Python Producer
   (fetch every 2 mins)
          |
   ---------------------
   |   Kafka Topics    |
   ---------------------
   |  t20_results      |
   |  odi_results      |
   |  test_results     |
   |  others_results   |
   ---------------------
          |
          v
   Python Consumer
          |
          v
       MongoDB
```

---

## 🚀 **Tech Stack**

| Component | Technology |
|----------|------------|
| Messaging | Apache Kafka (3 brokers, zookeeper removed) |
| Language | Python 3 |
| Database | MongoDB (with auth) |
| Libraries | confluent-kafka, pymongo, requests |
| Deployment | Docker Compose |

---

## 📁 **Folder Structure**

```
kafka-cricket-streaming/
│
├── docker-compose.yml
├── producer_cricket.py
├── consumers.py
├── requirements.txt
└── README.md
```

---

## 📦 **How to Run the Project**

### 1️⃣ Start Kafka + MongoDB Cluster
```
docker compose up -d
```

---

### 2️⃣ Run the Consumer First
```
python consumers.py
```

---

### 3️⃣ Run the Producer
```
python producer_cricket.py
```

Producer runs every **120 seconds** and publishes new match data.

---

## 🔍 **Testing Duplicates**
Our consumer prevents duplicates automatically using:

```
mongo_doc["_id"] = match_id
```

If the same match is re-sent, logs will show:

```
Duplicate document for id=XXXX; skipping insert.
```

---

## ⭐ Features

### ✔ Real-time streaming  
### ✔ Multi-topic Kafka pipeline  
### ✔ Automatic classification of cricket match types  
### ✔ MongoDB storage with deduplication  
### ✔ Fully Dockerized  
### ✔ Multi-broker Kafka cluster  
### ✔ Clean, production-ready Python code  

---

## 👨🏻‍💻 Author

**Vinay Konkathi**  
Data Engineer | Machine Learning Enthusiast  
GitHub: *(add your link here)*  

---

## 📜 License
This project is open for educational and personal use.

