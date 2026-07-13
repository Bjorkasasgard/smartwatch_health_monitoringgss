import os
import json
import random
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("\n Smartwatch simulation is active.\n")

counter = 1
try:
    while True:
        if random.choice(["normal", "kritis"]) == "normal":
            data = {
                "heart_rate_bpm": round(random.uniform(60.0, 95.0), 2),
                "saturasi_oksigen": round(random.uniform(96.0, 100.0), 2),
                "gejala_pusing": float(random.choice([0.0, 0.0, 0.0, 1.0]))
            }
        else:
            data = {
                "heart_rate_bpm": round(random.choice([random.uniform(35.0, 48.0), random.uniform(135.0, 170.0)]), 2),
                "saturasi_oksigen": round(random.uniform(85.0, 93.0), 2),
                "gejala_pusing": float(random.choice([0.0, 1.0]))
            }

        # Send data to Kafka instead of writing to a file
        producer.send('vitals_topic', value=data)
        producer.flush()
        
        print(f" [Smartwatch Kirim Data #{counter}]: {data}")
        counter += 1
        time.sleep(2)
        
except KeyboardInterrupt:
    print("\nSmartwatch simulator turned off.")