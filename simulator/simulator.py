import json
import time
import random
import math
from kafka import KafkaProducer, KafkaConsumer

# Configuration
KAFKA_BROKER = 'localhost:9092'
NUM_DRONES = 5
CENTER_LAT = 12.9716  # Bangalore, India
CENTER_LNG = 77.5946
STEP_SIZE = 0.0005    # Roughly 50 meters
UPDATE_INTERVAL = 1.0 # seconds

# Initialize Producer
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Initialize Consumer for commands
consumer = KafkaConsumer(
    'drone-commands',
    bootstrap_servers=[KAFKA_BROKER],
    group_id='simulator-group',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# Initialize Drone State
drones = {}
for i in range(1, NUM_DRONES + 1):
    drones[f"D{i}"] = {
        "id": f"D{i}",
        "lat": CENTER_LAT + random.uniform(-0.01, 0.01),
        "lng": CENTER_LNG + random.uniform(-0.01, 0.01),
        "target_lat": CENTER_LAT + random.uniform(-0.01, 0.01),
        "target_lng": CENTER_LNG + random.uniform(-0.01, 0.01),
        "speed": random.randint(10, 20),
        "battery": random.randint(80, 100),
        "status": "patrolling",
        "color": f"#{random.randint(0, 0xFFFFFF):06x}"
    }

def move_towards_target(drone):
    """Move drone one step towards its target"""
    d_lat = drone["target_lat"] - drone["lat"]
    d_lng = drone["target_lng"] - drone["lng"]
    dist = math.sqrt(d_lat**2 + d_lng**2)
    
    if dist < STEP_SIZE:
        if drone.get("status") == "manual_override":
            # Reached manual target, just hover there
            drone["lat"] = drone["target_lat"]
            drone["lng"] = drone["target_lng"]
        else:
            # Reached target, pick a new one
            drone["target_lat"] = CENTER_LAT + random.uniform(-0.01, 0.01)
            drone["target_lng"] = CENTER_LNG + random.uniform(-0.01, 0.01)
    else:
        # Move
        drone["lat"] += (d_lat / dist) * STEP_SIZE
        drone["lng"] += (d_lng / dist) * STEP_SIZE

def simulate():
    print(f"Starting Drone Simulator connected to {KAFKA_BROKER}...")
    try:
        iteration = 0
        while True:
            iteration += 1
            
            # Poll for commands
            messages = consumer.poll(timeout_ms=0)
            for tp, msgs in messages.items():
                for msg in msgs:
                    cmd = msg.value
                    if cmd.get('action') == 'move':
                        d_id = cmd.get('drone_id')
                        if d_id in drones:
                            drones[d_id]['target_lat'] = cmd.get('target_lat')
                            drones[d_id]['target_lng'] = cmd.get('target_lng')
                            drones[d_id]['status'] = 'manual_override'
                            print(f">>> Manual override for {d_id}: moving to {cmd.get('target_lat')}, {cmd.get('target_lng')}")

            # Every 10 iterations, forcefully make D1 and D2 get close (trigger collision logic)
            if iteration % 30 == 0:
                print(">>> Forcing D1 and D2 into close proximity for collision detection!")
                drones["D2"]["lat"] = drones["D1"]["lat"] + 0.0001
                drones["D2"]["lng"] = drones["D1"]["lng"] + 0.0001
                drones["D2"]["target_lat"] = drones["D1"]["target_lat"]
                drones["D2"]["target_lng"] = drones["D1"]["target_lng"]
                
            # Randomly drop a drone's battery dramatically to test low-battery alert
            if iteration % 40 == 0:
                unlucky = f"D{random.randint(1, NUM_DRONES)}"
                print(f">>> Dropping battery of {unlucky} to trigger low battery alert!")
                drones[unlucky]["battery"] = 15

            for d_id, d in drones.items():
                move_towards_target(d)
                
                # Slow battery drain
                if random.random() < 0.2:
                    d["battery"] = max(0, d["battery"] - 1)
                
                # If battery dies, stop moving
                if d["battery"] == 0:
                    d["status"] = "offline"
                    continue
                elif d["battery"] < 20:
                    d["status"] = "returning_to_base"
                elif d.get("status") != "manual_override":
                    d["status"] = "patrolling"

                # Publish location
                location_data = {
                    "drone_id": d["id"],
                    "lat": d["lat"],
                    "lng": d["lng"],
                    "speed": d["speed"],
                    "target_lat": d["target_lat"],
                    "target_lng": d["target_lng"],
                    "timestamp": time.time()
                }
                producer.send('drone-location', location_data)

                # Publish status
                status_data = {
                    "drone_id": d["id"],
                    "battery_level": d["battery"],
                    "task_status": d["status"],
                    "color": d["color"],
                    "timestamp": time.time()
                }
                producer.send('drone-status', status_data)

            producer.flush()
            print(f"Iter {iteration}: Published state for {NUM_DRONES} drones.")
            time.sleep(UPDATE_INTERVAL)
            
    except KeyboardInterrupt:
        print("Stopping simulator...")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        producer.close()

if __name__ == '__main__':
    # Wait for Kafka to be ready initially
    time.sleep(5)
    simulate()
