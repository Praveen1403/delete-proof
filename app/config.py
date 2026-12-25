"""Service addresses inside the compose network. Credentials are local-only dummies."""

PG_DSN = "host=postgres dbname=support user=postgres password=local-dev-only"
KAFKA_BOOTSTRAP = "kafka:9092"
TOPICS = {"support.public.customers": "customers", "support.public.tickets": "tickets"}

CONSUMER_GROUP = "delete-proof"

LAKEKEEPER = "http://lakekeeper:8181"
WAREHOUSE = "lake"
NAMESPACE = "support"
S3_ENDPOINT = "http://seaweedfs:8333"
SEAWEED_MASTER = "http://seaweedfs:9333"
TRINO = "http://trino:8080"
S3_KEY = "local-dev-key"
S3_SECRET = "local-dev-secret"

QDRANT_URL = "http://qdrant:6333"
COLLECTION = "tickets"  # an alias: erasing swaps the collection behind it
EMBED_MODEL = "nomic-embed-text"
EMBED_DIM = 768
CHAT_MODEL = "qwen3:14b"

# keys the hashes in reports. A real deployment must keep its own key secret, or the hashes can be guessed.
REPORT_KEY = b"local-dev-only"

# Postgres advisory locks: one writer to Iceberg and Qdrant at a time, and one erase at a time
WRITE_LOCK, ERASE_LOCK = 1, 2
