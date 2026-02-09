import json
from confluent_kafka import Producer
import random
import time
import os
import pandas as pd
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Load and clean dataset for ad data
file_path = os.getenv('DATASET_PATH', 'GroceryDataset.csv') # Ensure the correct path if running locally
ads_dataset = pd.read_csv(file_path)

# Extract relevant fields
ads_data = ads_dataset[['Title', 'Sub Category']].dropna().to_dict('records')

# Kafka Producer setup
producer_config = {
    'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
}
producer = Producer(producer_config)
subcategories = [
    "Bakery & Desserts", "Beverages & Water", "Breakfast", "Candy", "Cleaning Supplies", 
    "Coffee", "Deli", "Floral", "Gift Baskets", "Household", "Kirkland Signature Grocery", 
    "Laundry Detergent & Supplies", "Meat & Seafood", "Organic", "Pantry & Dry Goods", 
    "Paper & Plastic Products", "Poultry", "Seafood", "Snacks"
]

# Function to simulate user activity and send to Kafka
def generate_user_activity():
    ad_index = random.randint(0, len(ads_data) - 1)
    ad = ads_data[ad_index]
    ad_data = {
        'user_id': random.randint(1,100),
        'ad_id': ad_index + 1,
        'title': ad.get('Title', 'N/A'),
        'subcategory': random.choice(["Bakery & Desserts",
                                      "Beverages & Water",
                                      "Breakfast",
                                      "Candy",
                                      "Cleaning Supplies",
                                      "Coffee",
                                      "Deli",
                                      "Floral",
                                      "Gift Baskets",   
                                      "Household",
                                      "Kirkland Signature Grocery",
                                      "Laundry Detergent & Supplies",
                                      "Meat & Seafood",
                                      "Organic",
                                      "Pantry & Dry Goods",
                                      "Paper & Plastic Products",
                                      "Poultry",
                                      "Seafood",
                                      "Snacks"]),
        'activity': random.choice(['view', 'click', 'purchase', 'add_to_cart', 'wishlist']),
        'timestamp': time.time(),
        'device': random.choice(['mobile', 'desktop', 'tablet']),
        'location': random.choice(['US', 'IN', 'UK', 'CA', 'AU', 'DE', 'FR', 'BR', 'ZA', 'RU', 'CN', 'JP', 'KR', 'IT', 'ES', 'MX', 'NL', 'SE', 'SG', 'AE']),
        'ip_address': f"{random.randint(10, 255)}.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(0, 255)}",
        'device_os': random.choice(['iOS', 'Android', 'Windows', 'macOS', 'Linux']),
        'session_duration': int(min(300, max(5, random.expovariate(1/50)))),  # Time spent in seconds
        'discount_preference': random.choice([True, False]),  # Whether the user prefers discounted items
        'discount_percentage': random.choice([0, 5, 10, 15, 20, 25, 50]),
        'payment_method': random.choice(['Credit Card', 'PayPal', 'Cash on Delivery']),
        'purchase_history': random.sample(subcategories, k=random.randint(1, 3)),
        'cart_value': round(random.uniform(0, 200), 2),
        'avg_spend_per_order': round(random.uniform(5.0, 300.0), 2),
        'product_rating': round(random.uniform(1.0, 5.0), 1),
    }
    return ad_data

# Producer function to send messages to Kafka continuously
def send_messages():
    try:
        for _ in range(50):  # Adjust the range to control how many messages you want to send
            message = generate_user_activity()
            producer.produce('ad_user_activity_topic', key=str(message['user_id']), value=json.dumps(message))
            producer.flush()  # Ensure the message is sent
            print(f"Sent message: {message}")
            time.sleep(1)  # Simulate delay between messages (optional, for realism)
    except KeyboardInterrupt:
        print("Producer stopped.")

if __name__ == "__main__":
    print("Starting Kafka producer to send multiple messages...")
    send_messages()



