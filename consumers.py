import json
import logging
from datetime import datetime
from confluent_kafka import Consumer, KafkaException, KafkaError
from pymongo import MongoClient, errors as mongo_errors

# ----------------- LOGGER SETUP -----------------
logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s",
    level=logging.INFO,
    datefmt="%Y-%m-%d %H:%M:%S"
)

# ----------------- KAFKA CONFIG -----------------
KAFKA_BROKER = "localhost:19092"
GROUP_ID = "cricket-mongo-consumer-group"

consumer_conf = {
    "bootstrap.servers": KAFKA_BROKER,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True,
}

consumer = Consumer(consumer_conf)

# ----------------- TOPICS -----------------
TOPICS = ["t20_results", "odi_results", "test_results", "others_results"]
consumer.subscribe(TOPICS)
logging.info(f"Subscribed to topics: {TOPICS}")

# ----------------- MONGODB CONFIG -----------------
mongo_user = "admin"
mongo_pass = "admin"
mongo_host = "localhost"
mongo_port = 27017
mongo_db_name = "cricket_data"

mongo_uri = f"mongodb://{mongo_user}:{mongo_pass}@{mongo_host}:{mongo_port}/?authSource=admin"
mongo_client = MongoClient(mongo_uri)
db = mongo_client[mongo_db_name]

logging.info("Connected to MongoDB and Kafka.")

# Ensure indexes
for topic in TOPICS:
    try:
        db[topic].create_index("id", unique=False)
        db[topic].create_index([("_kafka_metadata.timestamp", 1)])
    except Exception:
        logging.warning(f"Could not create indexes for {topic} (non-fatal).")

# ----------------- CONSUMER LOOP -----------------
try:
    while True:
        msg = consumer.poll(timeout=1.0)

        if msg is None:
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                logging.error(f"Kafka error: {msg.error()}")
                raise KafkaException(msg.error())

        topic_name = msg.topic()

        try:
            raw = msg.value()
            if raw is None:
                logging.warning("Empty message value; skipping.")
                continue

            # Decode JSON
            try:
                value = json.loads(raw.decode("utf-8"))
            except Exception as e:
                logging.exception(f"Failed to decode JSON from topic {topic_name}: {e}")
                continue

            # ---------------- ADD KAFKA METADATA ----------------
            ts = msg.timestamp()[1]  # milliseconds since epoch
            kafka_meta = {
                "topic": topic_name,
                "partition": msg.partition(),
                "offset": msg.offset(),
                "timestamp": datetime.fromtimestamp(ts / 1000).isoformat() if ts else None,
            }
            value["_kafka_metadata"] = kafka_meta

            # ---------------- BUILD MONGO DOC ----------------
            mongo_doc = value.copy()
            doc_id = value.get("id")
            if doc_id:
                mongo_doc["_id"] = doc_id

            # ---------------- INSERT INTO MONGO ----------------
            try:
                db[topic_name].insert_one(mongo_doc)
            except mongo_errors.DuplicateKeyError:
                logging.info(f"Duplicate document for id={doc_id} in {topic_name}; skipping insert.")
                continue
            except Exception as e:
                logging.exception(f"Failed to insert into MongoDB collection {topic_name}: {e}")
                continue

            logging.info(
                f"Inserted record into MongoDB | topic={topic_name} "
                f"partition={msg.partition()} offset={msg.offset()}"
            )

        except Exception as e:
            logging.exception(f"Error processing message from topic {topic_name}: {e}")

except KeyboardInterrupt:
    logging.info("Consumer stopped manually.")

finally:
    consumer.close()
    mongo_client.close()
    logging.info("Closed Kafka and MongoDB connections.")
