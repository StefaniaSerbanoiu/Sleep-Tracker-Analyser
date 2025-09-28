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
json_file = 'biometric_analysis.json'


def analyze_biometric(df):
    def somn_recuperator(row):
        delta = row['tiredness_level_before_sleep'] - row['tiredness_level_after_sleep']
        return 'Da' if delta >= 2 else 'Nu'

    def factori_stres(row):
        factors = (row['heart_rate'] > 90) + (row['mood'] == 'sad')
        return 'Da' if factors >= 1 else 'Nu'

    df['Somn_Recuperator'] = df.apply(somn_recuperator, axis=1)
    df['Somn_Afectat'] = df.apply(factori_stres, axis=1)

    summary = {
        'start': df.iloc[0]['timestamp'],
        'end': df.iloc[-1]['timestamp'],
        'Somn_Recuperator': df['Somn_Recuperator'].mode()[0],
        'Somn_Afectat': df['Somn_Afectat'].mode()[0],
        'Puls_Mediu': round(df['heart_rate'].mean(), 1),
    }

    with open(json_file, 'a') as f:
        f.write(json.dumps(summary, ensure_ascii=False) + '\n')

    print(f"\n********** [Biometric Analysis] {summary['start']} -> {summary['end']}")
    print(f" Somn recuperator: {summary['Somn_Recuperator']}")
    print(f" Somn afectat de puls sau stare: {summary['Somn_Afectat']}")
    print(f" Puls mediu: {summary['Puls_Mediu']} bpm")


try:
    for msg in consumer:
        data = msg.value
        if 'heart_rate' in data and 'tiredness_level_before_sleep' in data:
            buffer.append(data)
            if len(buffer) == 3:
                df = pd.DataFrame(buffer)
                analyze_biometric(df)
        time.sleep(1)

except KeyboardInterrupt:
    print("---> Biometric consumer ended.")
    sys.exit(0)
