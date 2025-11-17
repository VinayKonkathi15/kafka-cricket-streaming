from confluent_kafka import Producer
import requests, json, time, logging
from datetime import datetime

print(">>> RUNNING CRICKET PRODUCER <<<")

# ------------------------------------
# Logging Setup
# ------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

# ------------------------------------
# Kafka Configuration
# ------------------------------------
p = Producer({'bootstrap.servers': 'localhost:19092'})

def delivery_report(err, msg):
    if err:
        logging.error(f"Delivery failed: {err}")
    else:
        logging.info(
            f"Delivered to {msg.topic()} | Partition {msg.partition()} | Key={msg.key().decode()}"
        )

# ------------------------------------
# Fetch Data + Categorize + Publish
# ------------------------------------
def fetch_and_publish():
    url = "https://api.cricapi.com/v1/matches?apikey=bf65eeba-1eab-4950-88c0-bc3adacf8740"

    logging.info("Fetching cricket match data...")

    response = requests.get(url)
    if response.status_code != 200:
        logging.error(f"API FAILED: {response.status_code}")
        return

    data = response.json()

    if "data" not in data:
        logging.error("API response missing 'data' field")
        return

    matches = data["data"]

    for match in matches:

        # ---- Filter: Only Completed Matches ----
        if not match.get("matchEnded", False):
            continue  # skip live/upcoming matches

        match_type = match.get("matchType", "").lower()

        # ---- Topic Based on Match Type ----
        if match_type == "t20":
            topic = "t20_results"
        elif match_type == "odi":
            topic = "odi_results"
        elif match_type == "test":
            topic = "test_results"
        else:
            topic = "others_results"

        # ---- Prepare Payload ----
        payload = {
            "id": match.get("id"),
            "name": match.get("name"),
            "matchType": match_type,
            "status": match.get("status"),
            "venue": match.get("venue"),
            "teams": match.get("teams"),
            "score": match.get("score"),
            "date": match.get("date"),
            "timestamp": datetime.utcnow().isoformat(),
        }

        payload_str = json.dumps(payload)

        # ---- Produce to Kafka ----
        p.produce(
            topic,
            key=str(match.get("id")),
            value=payload_str,
            callback=delivery_report
        )

    p.flush()
    logging.info("Publishing completed in this cycle\n")


# ------------------------------------
# Main Loop (Runs Every 2 Minutes)
# ------------------------------------
if __name__ == "__main__":
    logging.info("Cricket Producer Started...")

    while True:
        fetch_and_publish()
        logging.info("Sleeping for 2 minutes...\n")
        time.sleep(120)
