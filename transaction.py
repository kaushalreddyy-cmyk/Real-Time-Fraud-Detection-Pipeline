import time
import json
import random
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
TOPIC_NAME = 'transactions'
print("Starting transaction producer...")
while True:
    transaction = {
        'user_id': f'user_{random.randint(1, 5)}', # Random user from a pool of 5
        'amount': round(random.uniform(10.50, 500.99), 2),
        'timestamp': datetime.now().isoformat() # Current time in standard ISO format
    }
    
    producer.send(TOPIC_NAME, value=transaction)
    
    print(f"Sent transaction: {transaction}")
    time.sleep(random.uniform(0.5, 2.0))