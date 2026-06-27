import json
from kafka import KafkaConsumer

TOPIC_NAME = 'stock_market_data'

print(f"📥 Connecting to Kafka Broker on topic: '{TOPIC_NAME}'...")

# Initialize our consumer to listen to the live stream
consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=['host.docker.internal:9092'],
    auto_offset_reset='earliest', # Read from the very beginning of the topic if we haven't read it yet
    enable_auto_commit=True,      # Automatically acknowledge that we processed the messages
    value_deserializer=lambda x: json.loads(x.decode('utf-8')) # Convert raw JSON bytes back into a Python dict
)

print("🎧 Active and listening for incoming market packets... Press Ctrl+C to exit.\n")

try:
    for message in consumer:
        # Extract the dictionary value payload
        stock_data = message.value
        print(f"🔥 Streamed from Kafka Queue -> Ticker: {stock_data['ticker']} | Price: ${stock_data['current_price']} | Time: {stock_data['timestamp']}")
except KeyboardInterrupt:
    print("\n🛑 Consumer listening stream disconnected manually.")