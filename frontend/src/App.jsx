import React, { useState, useEffect } from 'react';
import { MapContainer, TileLayer, Marker, Popup, useMapEvents, Polyline } from 'react-leaflet';
import L from 'leaflet';
import io from 'socket.io-client';
import { AlertCircle, Navigation } from 'lucide-react';
import './index.css';

const socket = io('http://localhost:3001');

const createCustomIcon = (color, isSelected) => {
  const border = isSelected ? '3px solid #ffeb3b' : '2px solid white';
  const boxShadow = isSelected ? '0 0 10px #ffeb3b' : '0 0 5px rgba(0,0,0,0.5)';
  return L.divIcon({
    className: 'custom-div-icon',
    html: `<div style='background-color:${color || '#3b82f6'}; width:16px; height:16px; border-radius:50%; border:${border}; box-shadow: ${boxShadow}; transition: all 0.2s;'></div>`,
    iconSize: isSelected ? [20, 20] : [16, 16],
    iconAnchor: isSelected ? [10, 10] : [8, 8]
  });
};

function MapClickHandler({ selectedDrone }) {
  useMapEvents({
    click(e) {
      if (selectedDrone) {
        socket.emit('send_command', {
          action: 'move',
          drone_id: selectedDrone,
          target_lat: e.latlng.lat,
          target_lng: e.latlng.lng
        });
      }
    }
  });
  return null;
}

function App() {
  const [drones, setDrones] = useState({});
  const [alerts, setAlerts] = useState([]);
  const [selectedDrone, setSelectedDrone] = useState(null);

  useEffect(() => {
    socket.on('initial_state', (data) => {
      const state = {};
      data.forEach(d => { state[d.id] = d; });
      setDrones(state);
    });

    socket.on('drone_update', (data) => {
      setDrones(prev => ({
        ...prev,
        [data.id]: { ...(prev[data.id] || {}), ...data }
      }));
    });

    socket.on('alert_event', (data) => {
      // Avoid duplicate spam from high frequency events
      setAlerts(prev => {
        const isDuplicate = prev.length > 0 && prev[0].message === data.message;
        if (isDuplicate) return prev;
        return [data, ...prev].slice(0, 50);
      });
    });

    return () => {
      socket.off('initial_state');
      socket.off('drone_update');
      socket.off('alert_event');
    };
  }, []);

  return (
    <div className="app-container">
      <div className="map-container">
        <MapContainer center={[12.9716, 77.5946]} zoom={17} style={{ height: '100%', width: '100%' }}>
          <TileLayer
            url="https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}"
            attribution='Tiles &copy; Esri'
          />
          <MapClickHandler selectedDrone={selectedDrone} />
          {Object.values(drones).map(drone => (
            drone.lat && drone.lng ? (
              <React.Fragment key={drone.id}>
                {drone.target_lat && drone.target_lng && (
                  <Polyline 
                    positions={[[drone.lat, drone.lng], [drone.target_lat, drone.target_lng]]} 
                    color={selectedDrone === drone.id ? '#ffeb3b' : 'rgba(255,255,255,0.3)'} 
                    dashArray="5, 10" 
                  />
                )}
                <Marker 
                  position={[drone.lat, drone.lng]}
                  icon={createCustomIcon(drone.color, selectedDrone === drone.id)}
                  eventHandlers={{
                    click: () => {
                      setSelectedDrone(selectedDrone === drone.id ? null : drone.id);
                    }
                  }}
                >
                  <Popup>
                    <div style={{color: 'black'}}>
                      <strong>{drone.id}</strong><br/>
                      Status: {drone.status}<br/>
                      Battery: {drone.battery}%<br/>
                      Speed: {drone.speed} m/s
                    </div>
                  </Popup>
                </Marker>
              </React.Fragment>
            ) : null
          ))}
        </MapContainer>
      </div>
      
      <div className="sidebar">
        <h2>Swarm Intelligence Dashboard</h2>
        <p style={{color: '#888', fontSize: '0.9em', marginTop: '-5px'}}>Real-time Kafka & Flink Monitoring</p>
        
        <div style={{ padding: '10px', backgroundColor: 'rgba(255, 255, 255, 0.05)', borderRadius: '8px', marginTop: '15px' }}>
          <h3 style={{ fontSize: '1em', marginTop: 0, display: 'flex', alignItems: 'center' }}>
            <Navigation size={16} style={{marginRight: '8px'}}/> Drone Control
          </h3>
          <p style={{ fontSize: '0.85em', color: '#ccc', margin: '5px 0' }}>
            {selectedDrone ? 
              `Drone ${selectedDrone} selected. Click anywhere on the map to set a new destination.` : 
              "Click on a drone marker to select it for manual control."}
          </p>
        </div>
        
        <h3 style={{marginTop: '20px', fontSize: '1.1em'}}>Live Alerts Feed</h3>
        <div className="alerts-list">
          {alerts.length === 0 ? (
            <p style={{color: '#888', fontStyle: 'italic'}}>Listening for swarm events...</p>
          ) : (
            alerts.map((alert, idx) => (
              <div key={idx} className={`alert-item ${alert.type}`}>
                <div style={{display: 'flex', alignItems: 'center', marginBottom: '5px'}}>
                  {alert.type === 'collision' ? 
                    <AlertCircle color="#f44336" size={18} style={{marginRight: '8px'}} /> : 
                    <AlertCircle color="#ff9800" size={18} style={{marginRight: '8px'}} />
                  }
                  <strong style={{textTransform: 'capitalize'}}>{alert.type} Alert</strong>
                </div>
                <div style={{fontSize: '0.9em', color: '#ccc'}}>
                  {alert.message}
                  {alert.type === 'collision' && alert.distance && (
                    <div style={{marginTop: '4px', fontSize: '0.9em', color: '#ff9800'}}>
                      Distance: {(alert.distance * 111320).toFixed(1)} meters
                    </div>
                  )}
                </div>
              </div>
            ))
          )}
        </div>
      </div>
    </div>
  );
}

export default App;
