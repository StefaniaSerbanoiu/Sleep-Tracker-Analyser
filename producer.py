from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime
import threading


producer = KafkaProducer(bootstrap_servers='localhost:9092',
                         value_serializer=lambda v: json.dumps(v).encode('utf-8'))


def sleep_stats_producer():
    while True:
        data = {
            'timestamp': datetime.utcnow().isoformat(),
            'sleep_hours': round(random.uniform(4, 9), 1),
            'sleep_quality': random.randint(1, 10),
            'sleep_stage': random.choice(['light', 'deep', 'REM']),
        }
        print("Sleep Stats Sending:", data)
        producer.send('sleep-data', value=data)
        time.sleep(5)


def environment_producer():
    while True:
        data = {
            'timestamp': datetime.utcnow().isoformat(),
            'noise_level': round(random.uniform(2, 9), 1),
            'temperature': round(random.uniform(36.5, 37.5), 1)
        }
        print("Environment Sending:", data)
        producer.send('sleep-data', value=data)
        time.sleep(5)


def biometric_mood_producer():
    while True:
        tiredness_before = random.randint(1, 10)
        tiredness_after = max(1, tiredness_before - random.randint(1, 3))

        data = {
            'timestamp': datetime.utcnow().isoformat(),
            'heart_rate': random.randint(60, 100),
            'mood': random.choice(['happy', 'neutral', 'sad']),
            'tiredness_level_before_sleep': tiredness_before,
            'tiredness_level_after_sleep': tiredness_after
        }
        print("Biometric & Mood Sending:", data)
        producer.send('sleep-data', value=data)
        time.sleep(5)


# start threads
threads = [
    threading.Thread(target=sleep_stats_producer),
    threading.Thread(target=environment_producer),
    threading.Thread(target=biometric_mood_producer),
]


for t in threads:
    t.start()
    

for t in threads:
    t.join()
