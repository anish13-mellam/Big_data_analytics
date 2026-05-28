# Autonomous Drone Swarm Intelligence System 🚁

A real-time, event-driven mini-project demonstrating swarm intelligence using Apache Kafka, Apache Flink, Node.js, and React. 

## 🚀 Architecture Overview

This project simulates a swarm of drones flying over a geographic area. It streams telemetry data (location, battery, status) in real-time.

1.  **Drone Simulator (Python):** Generates smooth continuous movement data and publishes it to Kafka. It also injects anomalies (forced collisions, sudden battery drain) to demonstrate the system's responsiveness.
2.  **Apache Kafka (KRaft Mode):** Acts as the central nervous system. It handles high-throughput message ingestion without needing Zookeeper.
3.  **Apache Flink (PyFlink):** Consumes the raw Kafka streams to perform stateful event processing. It calculates distances between drones to detect collisions and monitors battery levels, publishing alerts back to Kafka.
4.  **Backend Node.js Server:** Uses `kafkajs` to consume all topics, maintains an in-memory state of the entire swarm, and uses `Socket.IO` to push live updates to the frontend.
5.  **Frontend React Dashboard:** Uses `react-leaflet` to visualize the swarm moving in real-time and displays alerts in a live feed.

### 📚 Kafka Topics

*   `drone-location`: Stream of `(drone_id, lat, lng, speed, timestamp)`.
*   `drone-status`: Stream of `(drone_id, battery_level, task_status)`.
*   `collision-alerts`: Produced by Flink when distance between two drones < threshold.
*   `task-requests`: Pending assignments for the swarm.
*   `optimized-paths`: (Future) Path calculations.
*   `drone-commands`: (Future) Backend/Frontend sending commands back to the swarm.

---

## 🛠️ Installation & Setup (WSL / Ubuntu)

### Prerequisites
*   Docker & Docker Compose
*   Java 11 (`sudo apt install openjdk-11-jdk`)
*   Python 3.10
*   Node.js 18.x

### Step 1: Start Kafka
```bash
./setup-kafka.sh
```
*This will spin up Kafka in KRaft mode on port 9092 and create the required topics.*

### Step 2: Setup Python Environments (Simulator & Flink)
```bash
# Terminal 2 - Simulator
cd simulator
pip install -r requirements.txt
python simulator.py
```

```bash
# Terminal 3 - Flink Processor
cd flink-processor
pip install -r requirements.txt
./download_jars.sh  # Downloads the Kafka connector JAR
python processor.py
```

### Step 3: Start Node.js Backend
```bash
# Terminal 4 - Backend
cd backend
npm install
npm start
```

### Step 4: Start React Frontend
```bash
# Terminal 5 - Frontend
cd frontend
npm install
npm run dev
```
*Open `http://localhost:5173` in your browser.*

---

## 🎯 Viva Q&A (Prepare for Marks)

**Q1: Why did you use Kafka instead of direct HTTP calls?**
**A:** In a swarm, hundreds of drones send telemetry every second. HTTP would bottleneck and fail under high concurrency. Kafka provides a distributed, fault-tolerant append-only log that easily handles thousands of messages per second, decoupling the drones from the processing engine.

**Q2: What is KRaft mode in Kafka?**
**A:** Older Kafka versions required Zookeeper to manage cluster metadata. KRaft (Kafka Raft) removes this dependency, using an internal Raft consensus protocol. It makes Kafka lighter, faster to start, and easier to manage locally.

**Q3: How does Flink handle the collision detection?**
**A:** The PyFlink job subscribes to the `drone-location` stream. We use a stateful flat-map function. For every new location event, it compares the drone's position against a globally maintained map of the latest positions of all other drones. If the Euclidean distance falls below our threshold, it emits a collision alert back to Kafka.

**Q4: Why use WebSockets (Socket.IO) instead of REST APIs in the backend?**
**A:** REST APIs require the client to constantly "poll" the server for updates, which is inefficient and slow. WebSockets provide a persistent, bidirectional connection allowing the backend to instantly "push" location updates and collision alerts to the React dashboard the millisecond they are processed.

**Q5: What is the purpose of the `drone-commands` topic?**
**A:** It makes the system bidirectional. While `drone-location` is telemetry (Drone -> System), `drone-commands` allows the dashboard or backend to re-route drones or assign new tasks (System -> Drone). This is crucial for a true autonomous intelligent system.

**Q6: What happens if a drone dies (0% battery)?**
**A:** The simulator stops emitting location updates for that drone and changes its status to 'offline'. The frontend will stop moving it, demonstrating the system's ability to handle node failures gracefully.
