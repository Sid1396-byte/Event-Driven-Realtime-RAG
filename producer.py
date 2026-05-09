import json
import time
import logging
from kafka import KafkaProducer
from websocket import create_connection, WebSocketConnectionClosedException

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "market_data"
BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@ticker"

def start_producer():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        retries=3
    )
    
    logging.info("Connecting to Binance WebSocket...")
    ws = create_connection(BINANCE_WS_URL)
    logging.info(f"Connected! Streaming live data to Kafka topic '{KAFKA_TOPIC}'...")

    try:
        while True:
            try:
                data = json.loads(ws.recv())
                
                event = {
                    "symbol": data['s'],
                    "price": float(data['c']),
                    "timestamp": int(data['E']),
                    "text": f"Market Tick: {data['s']} traded at {data['c']} USD."
                }
                
                producer.send(KAFKA_TOPIC, event)
                logging.info(f"Sent: {event['text']}")
                
                # Protect Gemini Quota: 1 event every 6 seconds
                time.sleep(6) 
                
            except WebSocketConnectionClosedException:
                logging.error("WebSocket dropped. Reconnecting...")
                ws = create_connection(BINANCE_WS_URL)
                
    except KeyboardInterrupt:
        logging.info("Gracefully shutting down producer...")
    finally:
        ws.close()
        producer.close()

if __name__ == "__main__":
    start_producer()