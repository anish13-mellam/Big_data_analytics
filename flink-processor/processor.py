import json
import math
import os
import time
from kafka import KafkaConsumer, KafkaProducer

# A simple global dictionary to hold the latest locations of drones.
# Note: For a production Flink job, we would use Flink's managed state (ValueState/MapState).
# However, due to Python 3.12 compatibility issues with PyFlink, this processor
# has been implemented in pure Python using kafka-python to ensure it runs
# smoothly on your current environment without requiring sudo/docker.
latest_locations = {}

def main():
    print("Starting Drone Swarm Processor (Pure Python fallback for PyFlink)...")
    
    consumer = KafkaConsumer(
        'drone-location', 'drone-status',
        bootstrap_servers=['localhost:9092'],
        group_id='flink-group',
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='latest'
    )
    
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    for message in consumer:
        try:
            data = message.value
            topic = message.topic
            
            if topic == 'drone-location':
                d_id = data.get('drone_id')
                lat = data.get('lat')
                lng = data.get('lng')
                
                if not d_id or lat is None or lng is None:
                    continue

                # Check distance against all other known drone locations
                for other_id, other_loc in latest_locations.items():
                    if other_id != d_id:
                        # Simple Euclidean distance
                        dist = math.sqrt((lat - other_loc[0])**2 + (lng - other_loc[1])**2)
                        if dist < 0.0002:  # Threshold for collision
                            alert = {
                                "type": "collision",
                                "drone1": d_id,
                                "drone2": other_id,
                                "distance": round(dist, 6),
                                "message": f"Collision Warning: {d_id} and {other_id} are too close!"
                            }
                            producer.send('collision-alerts', alert)
                            print(f"Emitted collision alert: {alert['message']}")
                
                # Update the latest location for this drone
                latest_locations[d_id] = (lat, lng)
                
            elif topic == 'drone-status':
                if data.get('battery_level', 100) < 20:
                    alert = {
                        "type": "battery",
                        "drone_id": data.get("drone_id"),
                        "battery_level": data.get("battery_level"),
                        "message": f"Low Battery Warning: {data.get('drone_id')} is at {data.get('battery_level')}%"
                    }
                    producer.send('collision-alerts', alert)
                    print(f"Emitted battery alert: {alert['message']}")
                    
        except Exception as e:
            print(f"Error processing message: {e}")

if __name__ == '__main__':
    # Wait for Kafka to be ready initially
    time.sleep(5)
    main()
