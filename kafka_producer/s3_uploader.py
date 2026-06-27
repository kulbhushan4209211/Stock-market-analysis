import json
import boto3
from datetime import datetime
from kafka import KafkaConsumer
import os
from dotenv import load_dotenv

# ==========================================
# 1. SYSTEM CONFIGURATION
# ==========================================
TOPIC_NAME = 'stock_market_data'
BUCKET_NAME = 'kul-stock-market-data-lake' # <-- Change to your real bucket name
load_dotenv()
aws_access_key = os.getenv("AWS_ACCESS_KEY_ID")
aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION = 'ap-south-1' # <-- Change if your bucket isn't in Mumbai

# ==========================================
# 2. INITIALIZE CLIENTS
# ==========================================
# Initialize the secure AWS S3 Client session
s3_client = boto3.client(
    's3',
    aws_access_key_id=AWS_ACCESS_KEY,
    aws_secret_access_key=AWS_SECRET_KEY,
    region_name=AWS_REGION
)

# Initialize Kafka Consumer targeting our local broker
consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=['host.docker.internal:9092'],
    auto_offset_reset='earliest', # Listen for new data coming in right now
    value_deserializer=None, # We want raw bytes to stream smoothly to S3
    enable_auto_commit=True,
    consumer_timeout_ms=5000
)

print(f"☁️ Cloud Bridge Active. Monitoring Kafka topic '{TOPIC_NAME}'...")
print(f"📤 Target Cloud Destination: s3://{BUCKET_NAME}/raw_market_data/\n")

# ==========================================
# 3. CORE STREAMING LOOP
# ==========================================
try:
    for message in consumer:
        print(message,'message here')
        # 1. Parse message metadata to create clean, structured file names
        now = datetime.now()
        timestamp_str = now.strftime('%Y%m%d_%H%M%S')
        
        # Parse the bytes to extract the ticker name for the filename
        payload_data = json.loads(message.value.decode('utf-8'))
        ticker = payload_data.get('ticker', 'UNKNOWN')
        
        # 2. Define the exact path inside your cloud S3 bucket
        # e.g., raw_market_data/20260623_180000_AAPL.json
        s3_file_key = f"raw_market_data/{timestamp_str}_{ticker}.json"
        
        print(f"📦 Packaging data packet for {ticker}...")
        
        # 3. Upload the JSON payload directly to the cloud S3 bucket
        s3_client.put_object(
            Bucket=BUCKET_NAME,
            Key=s3_file_key,
            Body=message.value # Pushing the raw JSON bytes straight to AWS
        )
        
        print(f"🚀 Successfully uploaded to AWS S3 -> {s3_file_key}")
        print("-" * 50)

except KeyboardInterrupt:
    print("\n🛑 Cloud Bridge disconnected manually.")
except Exception as e:
    print(f"❌ Critical pipeline error: {e}")