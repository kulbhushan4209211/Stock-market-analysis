import time
import json
from datetime import datetime
import finnhub
from kafka import KafkaProducer

# 1. Configuration Constants
FINNHUB_API_KEY = 'd8t76fpr01qh5rf3detgd8t76fpr01qh5rf3deu0'  # <--- Paste your key here
TOPIC_NAME = 'stock_market_data'

# Finnhub free tier limits us to US markets, let's track the top 10 US tech giants
TOP_10_STOCKS = ['AAPL', 'MSFT', 'GOOGL', 'AMZN', 'NVDA', 'META', 'TSLA', 'BRK.A', 'V', 'JPM']

# 2. Initialize Clients
# Initialize Finnhub Client
finnhub_client = finnhub.Client(api_key=FINNHUB_API_KEY)

# Initialize Kafka Producer targeting our Dockerized Kafka instance
producer = KafkaProducer(
    bootstrap_servers=['host.docker.internal:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def fetch_real_stock_quote(symbol):
    """
    Fetches real-time price quotes using the Finnhub REST client endpoint.
    """
    try:
        # Finnhub client quote endpoint returns current price, high, low, open, close
        quote = finnhub_client.quote(symbol)
        
        # Format raw API response into our customized enterprise JSON payload
        payload = {
            'ticker': symbol,
            'current_price': quote['c'],   # c = Current Price
            'high_price': quote['h'],      # h = High Price of the day
            'low_price': quote['l'],       # l = Low Price of the day
            'open_price': quote['o'],      # o = Open Price of the day
            'previous_close': quote['pc'], # pc = Previous Close Price
            'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        }
        print(payload)
        return payload
    except Exception as e:
        print(f"⚠️ Failed to pull quote data for symbol {symbol}: {e}")
        return None

def run_ingestion_pipeline():
    print(f"\n📡 Requesting live data packet from Finnhub API at {datetime.now()}...")
    
    for symbol in TOP_10_STOCKS:
        stock_record = fetch_real_stock_quote(symbol)
        
        if stock_record and stock_record['current_price'] != 0:
            # Broadcast payload over network to our Kafka broker
            producer.send(TOPIC_NAME, value=stock_record)
            print(f"✅ Transmitted -> {symbol} current price: ${stock_record['current_price']}")
            
            # Brief rate-limit sleep to play nice with Finnhub's free tier limits
            time.sleep(0.5) 
            
    # Force push everything inside the buffer memory over the socket pipeline
    producer.flush()
    print("📥 Stream chunk successfully committed to Kafka topic logs.")

if __name__ == '__main__':
    run_ingestion_pipeline()