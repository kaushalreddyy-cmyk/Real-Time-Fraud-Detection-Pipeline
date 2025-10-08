import json
from kafka import KafkaConsumer
consumer = KafkaConsumer(
    'fraudulent_transactions',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='alerting-group',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Starting alerting service...")

for message in consumer:
    alert_data = message.value
    print("\nFRAUD ALERT!")
    print(f"Suspicious activity detected for user: {alert_data['user_id']}")
    print(f"Alert details: {alert_data}")
    print("--------------------------------------\n")