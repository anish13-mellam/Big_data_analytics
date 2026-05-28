#!/bin/bash
# 1. Setup Python Virtual Environment
echo "Setting up Python venv..."
python3.11 -m venv venv
source venv/bin/activate
pip install "setuptools<70.0.0" wheel
pip install -r simulator/requirements.txt
pip install -r flink-processor/requirements.txt
deactivate

# 2. Setup Kafka KRaft
echo "Setting up Kafka KRaft mode..."
cd kafka
rm -rf /tmp/kraft-combined-logs || true
CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format -t $CLUSTER_ID -c config/kraft/server.properties
# Run Kafka as a daemon
bin/kafka-server-start.sh -daemon config/kraft/server.properties
cd ..

echo "Waiting for Kafka to start..."
sleep 10

# Create topics
echo "Creating topics..."
TOPICS=("drone-location" "drone-status" "task-requests" "collision-alerts" "optimized-paths" "drone-commands")
for TOPIC in "${TOPICS[@]}"; do
  kafka/bin/kafka-topics.sh --create --topic "$TOPIC" --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 --if-not-exists || true
done

# 3. Start Backend
echo "Starting Node.js Backend..."
cd backend
npm install
nohup node server.js > backend.log 2>&1 &
cd ..

# 4. Start Flink Processor
echo "Starting Flink Processor..."
cd flink-processor
./download_jars.sh
source ../venv/bin/activate
nohup python processor.py > processor.log 2>&1 &
deactivate
cd ..

# 5. Start Simulator
echo "Starting Drone Simulator..."
cd simulator
source ../venv/bin/activate
nohup python simulator.py > simulator.log 2>&1 &
deactivate
cd ..

# 6. Start Frontend
echo "Starting React Frontend..."
cd frontend
npm install
nohup npm run dev > frontend.log 2>&1 &
cd ..

echo "Everything is running in the background!"
echo "Check backend/backend.log, flink-processor/processor.log, simulator/simulator.log, and frontend/frontend.log for outputs."
