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
json_file = 'sleep_stats_analysis.json'


def analyze_sleep(df):
    df['Suficient_Dormit'] = df['sleep_hours'].apply(lambda x: 'Da' if x >= 7 else 'Nu')
    df['Calitate_Somn_Scazuta'] = df['sleep_quality'].apply(lambda x: 'Da' if x < 6 else 'Nu')

    summary = {
        'start': df.iloc[0]['timestamp'],
        'end': df.iloc[-1]['timestamp'],
        'Suficient_Dormit': df['Suficient_Dormit'].mode()[0],
        'Calitate_Somn_Scazuta': df['Calitate_Somn_Scazuta'].mode()[0],
        'Ore_Somn_Medie': round(df['sleep_hours'].mean(), 2),
        'Calitate_Somn_Medie': round(df['sleep_quality'].mean(), 1),
    }

    with open(json_file, 'a') as f:
        f.write(json.dumps(summary, ensure_ascii=False) + '\n')

    print(f"\n========== [Sleep Stats Analysis] {summary['start']} -> {summary['end']}")
    print(f" Ore suficiente somn? {summary['Suficient_Dormit']}")
    print(f" Calitate somn scăzută? {summary['Calitate_Somn_Scazuta']}")
    print(f" Ore somn medie: {summary['Ore_Somn_Medie']}")
    print(f" Calitate medie: {summary['Calitate_Somn_Medie']}")


try:
    for msg in consumer:
        data = msg.value
        if 'sleep_hours' in data and 'sleep_quality' in data:
            buffer.append(data)
            if len(buffer) == 3:
                df = pd.DataFrame(buffer)
                analyze_sleep(df)
        time.sleep(1)

except KeyboardInterrupt:
    print("---> Sleep stats consumer ended.")
    sys.exit(0)
