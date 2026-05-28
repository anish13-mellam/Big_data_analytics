const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { Kafka, Partitioners } = require('kafkajs');
const cors = require('cors');

const app = express();
app.use(cors());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

// In-memory state
const droneState = {};

// Setup Kafka
const kafka = new Kafka({
  clientId: 'drone-backend',
  brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'backend-web-group' });
const producer = kafka.producer({ createPartitioner: Partitioners.LegacyPartitioner });

const TOPICS = [
  'drone-location', 
  'drone-status', 
  'collision-alerts', 
  'task-requests',
  'drone-commands'
];

async function runKafka() {
  await producer.connect();
  await consumer.connect();
  
  for (const topic of TOPICS) {
    await consumer.subscribe({ topic, fromBeginning: false });
  }

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      if (!message.value) return;
      const data = JSON.parse(message.value.toString());
      
      if (topic === 'drone-location') {
        const id = data.drone_id;
        if (!droneState[id]) droneState[id] = {};
        droneState[id].lat = data.lat;
        droneState[id].lng = data.lng;
        droneState[id].speed = data.speed;
        droneState[id].target_lat = data.target_lat;
        droneState[id].target_lng = data.target_lng;
        droneState[id].id = id;
        
        io.emit('drone_update', droneState[id]);
      } 
      else if (topic === 'drone-status') {
        const id = data.drone_id;
        if (!droneState[id]) droneState[id] = {};
        droneState[id].battery = data.battery_level;
        droneState[id].status = data.task_status;
        if (data.color) droneState[id].color = data.color;
        
        io.emit('drone_update', droneState[id]);
      }
      else if (topic === 'collision-alerts') {
        io.emit('alert_event', data);
      }
      else if (topic === 'task-requests' || topic === 'drone-commands') {
        io.emit('command_event', { topic, ...data });
      }
    },
  });
}

io.on('connection', (socket) => {
  console.log('Client connected:', socket.id);
  // Send current state to new clients
  socket.emit('initial_state', Object.values(droneState));
  
  // Handle commands from frontend to Kafka
  socket.on('send_command', async (cmdData) => {
    try {
      await producer.send({
        topic: 'drone-commands',
        messages: [{ value: JSON.stringify(cmdData) }]
      });
      console.log('Published command:', cmdData);
    } catch (e) {
      console.error('Failed to send command to Kafka:', e);
    }
  });

  socket.on('disconnect', () => {
    console.log('Client disconnected:', socket.id);
  });
});

runKafka().catch(console.error);

const PORT = 3001;
server.listen(PORT, () => {
  console.log(`Backend Server running on port ${PORT}`);
});
