from kafka import KafkaConsumer
import json
import pandas as pd
from collections import deque
import os
import time
import sys


consumer = KafkaConsumer('sleep-data',
                         bootstrap_servers='localhost:9092',
                         value_deserializer=lambda m: json.loads(m.decode('utf-8')))


buffer = deque(maxlen=3)
json_file = 'environment_analysis.json'


def analyze_environment(df):
    def noisy(row):
        return 'Da' if row['noise_level'] > 6 else 'Nu'

    def high_temp(row):
        return 'Da' if row['temperature'] > 37 else 'Nu'

    df['Zgomot_Ridicat'] = df.apply(noisy, axis=1)
    df['Temperatura_Ridicata'] = df.apply(high_temp, axis=1)

    summary = {
        'start': df.iloc[0]['timestamp'],
        'end': df.iloc[-1]['timestamp'],
        'Zgomot_Ridicat': df['Zgomot_Ridicat'].mode()[0],
        'Temperatura_Ridicata': df['Temperatura_Ridicata'].mode()[0],
        'Temp_Medie': round(df['temperature'].mean(), 2),
        'Zgomot_Mediu': round(df['noise_level'].mean(), 1),
    }

    with open(json_file, 'a') as f:
        f.write(json.dumps(summary, ensure_ascii=False) + '\n')

    print(f"\n~~~~~~~~~~ [Environment Analysis] {summary['start']} -> {summary['end']}")
    print(f" Zgomot ridicat? {summary['Zgomot_Ridicat']}")
    print(f" Temperatura ridicată? {summary['Temperatura_Ridicata']}")
    print(f" Zgomot mediu: {summary['Zgomot_Mediu']}")
    print(f" Temperatură medie: {summary['Temp_Medie']}°C")


try:
    for msg in consumer:
        data = msg.value
        if 'noise_level' in data and 'temperature' in data:
            buffer.append(data)
            if len(buffer) == 3:
                df = pd.DataFrame(buffer)
                analyze_environment(df)
        time.sleep(1)

except KeyboardInterrupt:
    print("---> Environment consumer ended.")
    sys.exit(0)
