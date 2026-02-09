# Kafka Ad Recommendation 

This project simulates user activity on grocery ads, streams it through Kafka, and generates ad recommendations using sentence embeddings. Results are indexed into Elasticsearch.

## What it does
- Produces synthetic user activity events from `GroceryDataset.csv` and publishes to `ad_user_activity_topic`.
- Consumes events, finds similar subcategories using a SentenceTransformer model, and recommends ads.
- Indexes recommendations into Elasticsearch (`ad_recommendations` index).

## Tech stack
- Python
- Kafka (Confluent client)
- SentenceTransformers (RoBERTa)
- Elasticsearch

## Setup
1. Create and activate a virtual environment.
2. Install dependencies:

```bash
pip install confluent-kafka pandas sentence-transformers scikit-learn elasticsearch python-dotenv
```

3. Configure environment variables in `.env`:

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
ELASTICSEARCH_URL=https://localhost:9200
ELASTICSEARCH_USERNAME=elastic
ELASTICSEARCH_PASSWORD=change_me
DATASET_PATH=GroceryDataset.csv
```

## Run
1. Start Kafka and Elasticsearch locally.
2. Start the producer:

```bash
python testpro.py
```

3. Start the consumer:

```bash
python testcon.py
```

## Notes
- `GroceryDataset.csv` is required for both producer and consumer.
- Keep `.env` out of version control and avoid committing large datasets.