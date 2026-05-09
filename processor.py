import logging
from quixstreams import Application
from google import genai
from qdrant_client import QdrantClient
from qdrant_client.models import VectorParams, Distance, PointStruct

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- Configurations ---
GEMINI_API_KEY = "YOUR_GEMINI_API_KEY_HERE"  # <-- PASTE YOUR KEY HERE
KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "market_data"
QDRANT_URL = "http://localhost:6333"
COLLECTION_NAME = "realtime_events"

# --- Client Initialization ---
ai_client = genai.Client(api_key=GEMINI_API_KEY)
q_client = QdrantClient(QDRANT_URL)

# Setup Qdrant schema - FIXED TO 3072 FOR GEMINI-EMBEDDING-2
if not q_client.collection_exists(COLLECTION_NAME):
    q_client.create_collection(
        collection_name=COLLECTION_NAME,
        vectors_config=VectorParams(size=3072, distance=Distance.COSINE)
    )

def embed_and_store(event_data: dict):
    """Processes a single event: generates embedding and saves to vector DB."""
    try:
        text_content = event_data["text"]
        
        # 1. Embed using the latest Gemini embedding model
        response = ai_client.models.embed_content(
            model="gemini-embedding-2",
            contents=text_content
        )
        vector = response.embeddings[0].values

        # 2. Upsert to Qdrant Vector DB
        q_client.upsert(
            collection_name=COLLECTION_NAME,
            points=[PointStruct(
                id=event_data["timestamp"], 
                vector=vector, 
                payload=event_data
            )]
        )
        logging.info(f"Successfully Indexed: {text_content}")
        return event_data 

    except Exception as e:
        logging.error(f"Failed to process event: {e}")
        return None

# --- Quix Streams Pipeline ---
def run_pipeline():
    app = Application(broker_address=KAFKA_BROKER, consumer_group="rag_processor_group")
    topic = app.topic(KAFKA_TOPIC, value_deserializer="json")
    
    sdf = app.dataframe(topic)
    sdf = sdf.apply(embed_and_store)
    
    logging.info("Starting Quix Streams Processor. Waiting for data...")
    app.run(sdf)

if __name__ == "__main__":
    run_pipeline()