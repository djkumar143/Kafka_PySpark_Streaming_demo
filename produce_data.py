import time
import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092', 'localhost:9094', 'localhost:9096'],
    value_serializer = lambda v: json.dumps(v).encode('utf-8')
)

print("Producer is running.")

try:
    for i in range(100):
        data = {
            'message_id': i,
            'status': 'learning_kafka'
        }
        producer.send('test-topic', data)
        print(f"Sent:{data}")
        time.sleep(1)
except KeyboardInterrupt:
    print("Producer stopped.")
finally:
    print("Flushing remaining messages in buffer.")
    producer.flush()
    producer.close()