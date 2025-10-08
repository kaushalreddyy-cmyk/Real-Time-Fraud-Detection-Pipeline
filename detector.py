import json
from datetime import datetime, timedelta
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='fraud-detector-group',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

user_transactions = {}
ONE_MINUTE = timedelta(minutes=1)
FRAUD_TOPIC = 'fraudulent_transactions'

print("Starting fraud detector service...")
for message in consumer:
    transaction = message.value
    user_id = transaction['user_id']
    timestamp_str = transaction['timestamp']
    timestamp = datetime.fromisoformat(timestamp_str)

    
    if user_id not in user_transactions:
        user_transactions[user_id] = []

    
    now = datetime.now()
    recent_transactions = [
        t for t in user_transactions[user_id] if now - t < ONE_MINUTE
    ]


    recent_transactions.append(timestamp)
    
    
    if len(recent_transactions) > 3:
        alert = {
            'user_id': user_id,
            'reason': 'More than 3 transactions in the last minute',
            'timestamps': [t.isoformat() for t in recent_transactions]
        }
        producer.send(FRAUD_TOPIC, value=alert)
        print(f"!!! Detected suspicious activity for {user_id} !!!")
        recent_transactions = []

    user_transactions[user_id] = recent_transactions
    print(f"Processed transaction for {user_id}, current count: {len(recent_transactions)}")