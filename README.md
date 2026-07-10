# Fleet Management System (FMS) Backend

The Fleet Management System (FMS) Backend is a real-time, event-driven Node.js service designed to monitor, track, and manage vehicle fleet operations. Built on Express and utilizing WebSockets (`ws`), it interfaces with a PostgreSQL database to manage vehicle sessions and state, and relies on Apache Kafka for asynchronous, bidirectional messaging with other microservices (such as the mobile application backend and mock devices). 

This backend bridges telemetry and state-change data from vehicles, allowing multiple FMS portals to monitor and command the same vehicles simultaneously in real time.

---

## Features
- **Real-Time WebSockets Engine**: Multiplexes connection events, status broadcasts, and command pipelines between active FMS clients and the backend.
- **Kafka-WebSocket Bridge**: Facilitates bidirectional event-streaming.
  - **Consumes from App Backend** (`app-to-fms-events`): Processes incoming events such as `HEARTBEAT`, `VEHICLE_LINKED`, `VEHICLE_DISCONNECTED`, `STATE_UPDATE`, and `SESSION_CLEANUP`.
  - **Publishes to App Backend** (`fms-to-app-events`): Forwards events such as `COMMAND` requests (e.g. toggling headlights, air conditioning, ignition), `STATE_UPDATE` actions, and manual client disconnects.
- **Active Connection Registry**: Tracks multiple active FMS portals per vehicle using an in-memory Map of Sets, enabling collaborative vehicle monitoring.
- **Dynamic Vehicle Tracking & Status APIs**:
  - `GET /api/getAllVehicles`: Retrieves active, online vehicle states and locations.
  - Computes online state dynamically based on a 3-minute heartbeat threshold.
  - Format times into relative strings (e.g., "X mins ago").
- **OTP Verification Flow**: Handles vehicle authentication and linking over WebSockets, implementing a 3-attempt limit to secure vehicle control.
- **Database Persistence**: Periodically updates coordinates, status flags, and timestamps within the `vehicle_sessions` and `vehicle_state` PostgreSQL tables.
- **Graceful Shutdown**: Intercepts `SIGINT` signals to safely close PostgreSQL connection pools, terminate WebSocket channels, and close Kafka producers and consumers.

---

## File Structure
```text
fms-backend/
├── Dockerfile                 # Docker configuration for production containerization
├── docker-compose.yml         # Dev services setup (Zookeeper, Kafka, Kafka UI)
├── package.json               # Node.js dependencies, scripts, and package metadata
├── .env                       # Environment configuration file
├── .gitignore                 # Files and folders ignored by Git tracking
└── src/
    ├── app.js                 # Express application setup, HTTP middleware, and global error handling
    ├── server.js              # Server entry point; initializes HTTP server, WebSockets, Kafka, and shutdown listeners
    ├── apis/                  # Express REST routes & WS controllers
    │   ├── index.js           # REST Route router definitions
    │   ├── getAllVehicles.js  # Queries database for active vehicles and builds formatted state responses
    │   └── verifyOtp.js       # Authenticates vehicles, handles retry limit, and broadcasts linked notifications
    ├── config/                # Configurations for DB, WebSockets, and environment parser
    │   ├── db.js              # PostgreSQL client connection pool setup and query interface
    │   ├── env.js             # Environment validation loader (asserts all required keys exist)
    │   └── ws.js              # WS Server initializer and incoming event router
    ├── services/              # External clients
    │   └── kafka/             # Kafka client, consumer, and producer implementations
    │       ├── kafkaClient.js     # Configures KafkaJS instances, connections, and retry limits
    │       ├── kafkaConsumer.js   # Subscribes to the app-to-fms topic and handles event routing
    │       ├── kafkaProducer.js   # Publishes payloads to the fms-to-app topic
    │       └── kafkaService.js    # Orchestrates connections for both producer and consumer
    ├── sockets/               # Real-time WebSocket routing
    │   ├── kafka.bridge.js    # Subscribes to Kafka consumers and broadcasts to connected FMS WebSocket portals
    │   └── socket.registry.js # Thread-safe in-memory map tracking all active portal sockets by vehicle
    └── utils/                 # Utility helpers
        └── logger.js          # Preformatted timestamped logging system
```

---

## Environment Variables Configuration

Copy the template below to create your `.env` file in the root of the project directory.

```bash
# Server Config
PORT=8003
NODE_ENV=development

# WebSockets Config
WS_HEARTBEAT_INTERVAL=30000
SESSION_TTL_MS=900000
WS_URL=ws://localhost:8003

# Database Config
DB_HOST=localhost
DB_PORT=5432
DB_USER=postgres
DB_PASSWORD=your_password
DB_NAME=postgres

# Kafka Config
KAFKA_BROKERS=localhost:9092
KAFKA_CLIENT_ID=fms-backend
KAFKA_TOPIC_APP_TO_FMS=app-to-fms-events
KAFKA_TOPIC_FMS_TO_APP=fms-to-app-events

# Logging
DEBUG=false
```

### Config Variable Details
- `PORT`: Network port on which the Express and WebSocket servers listen.
- `NODE_ENV`: Application mode (e.g., `development`, `production`). In `production`, database connection uses SSL.
- `WS_HEARTBEAT_INTERVAL`: Interval in milliseconds for sending heartbeat ping checks to keep socket connections open.
- `SESSION_TTL_MS`: Inactivity limit for caching active sessions.
- `WS_URL`: The websocket protocol URL prefix used by clients connecting to the socket server.
- `DB_*`: Connection parameters mapping to the active PostgreSQL database instance.
- `KAFKA_BROKERS`: Comma-separated addresses of Kafka message brokers.
- `KAFKA_CLIENT_ID`: Identification key sent to Kafka brokers for tracking application connections.
- `KAFKA_TOPIC_APP_TO_FMS`: The topic name FMS-Backend consumes for vehicle activity logs.
- `KAFKA_TOPIC_FMS_TO_APP`: The topic name FMS-Backend publishes vehicle commands and status actions to.
- `DEBUG`: Set to `true` to enable verbose logging in logger console outputs.
