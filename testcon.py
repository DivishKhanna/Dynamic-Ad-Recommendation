import json
import pandas as pd
import os
from dotenv import load_dotenv
from confluent_kafka import Consumer
from sentence_transformers import SentenceTransformer
from sklearn.metrics.pairwise import cosine_similarity
from elasticsearch import Elasticsearch, ConnectionTimeout  #  Added timeout exception

# Load BERT model
bert_model = SentenceTransformer('all-roberta-large-v1')
# Load environment variables
load_dotenv()

# Load and clean dataset for ad data
file_path = os.getenv('DATASET_PATH', 'GroceryDataset.csv') # Ensure the correct path if running locally
ads_dataset = pd.read_csv(file_path)
ads_data = ads_dataset[['Title', 'Sub Category']].dropna().to_dict('records')
subcategories = list(set(ad['Sub Category'] for ad in ads_data))
subcategory_embeddings = bert_model.encode(subcategories)

# Kafka Consumer setup
consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'ad-recommendation-group',
    'auto.offset.reset': 'earliest'
}
consumer = Consumer(consumer_config)
consumer.subscribe(['ad_user_activity_topic'])

#  Elasticsearch client setup
password = "hNV6GtyFhShZMfy1d7QE"
es = Elasticsearch(
    "https://localhost:9200",
    basic_auth=("elastic", password),
    verify_certs=False,             # okay for local dev
    request_timeout=30              # increased timeout
)

def recommend_ads(user_activity):
    """Recommend ads and send results to Elasticsearch."""
    user_subcategory = user_activity.get('subcategory')
    session_duration = user_activity.get('session_duration', 0)
    purchase_history = user_activity.get('purchase_history', [])

    if not user_subcategory:
        print(f"No subcategory found for User {user_activity.get('user_id', 'unknown')}.")
        return

    user_embedding = bert_model.encode([user_subcategory])
    cosine_similarities = cosine_similarity(user_embedding, subcategory_embeddings).flatten()
    similar_indices = cosine_similarities.argsort()[-4:-1][::-1]
    similar_subcategories = [subcategories[i] for i in similar_indices]

    print(f"Similar subcategories for '{user_subcategory}': {similar_subcategories}")

    recommended_ads = []
    for subcat in similar_subcategories:
        ads_in_subcat = [ad['Title'] for ad in ads_data if ad['Sub Category'] == subcat]
        recommended_ads.extend(ads_in_subcat)

    if purchase_history:
        purchase_based_ads = [ad['Title'] for ad in ads_data if ad['Sub Category'] in purchase_history]
        recommended_ads = purchase_based_ads + recommended_ads

    recommended_ads = sorted(set(recommended_ads), key=lambda x: session_duration, reverse=True)[:3]

    result = {
        "user_id": user_activity.get("user_id"),
        "subcategory": user_subcategory,
        "session_duration": session_duration,
        "purchase_history": purchase_history,
        "recommended_ads": recommended_ads,
        "timestamp": user_activity.get("timestamp"),
        "location": user_activity.get("location"),
        "device": user_activity.get("device"),
        "activity": user_activity.get("activity")
    }

    if recommended_ads:
        print(f"Recommended ads for User {result['user_id']} in Subcategory '{user_subcategory}': {recommended_ads}")
    else:
        print(f"No suitable recommendations found.")

    # ✅ Send to Elasticsearch with error handling
    try:
        es.index(index="ad_recommendations", document=result)
    except ConnectionTimeout:
        print("❌ Elasticsearch connection timed out while indexing.")
    except Exception as e:
        print(f"❌ Failed to index to Elasticsearch: {e}")

def receive_message():
    """Consume Kafka messages and process user activity."""
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue

            try:
                user_activity = json.loads(msg.value().decode('utf-8'))
                print(f"Received user activity: {user_activity}")
                recommend_ads(user_activity)
            except (json.JSONDecodeError, KeyError) as e:
                print(f"Error processing message: {e}")
    except KeyboardInterrupt:
        print("Consumer stopped.")
    finally:
        consumer.close()

if __name__ == "__main__":
    print("Starting Kafka consumer to receive messages and recommend ads using BERT...")
    receive_message()
