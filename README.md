# Real-Time Streaming Pipeline: Debezium CDC + Kafka + Spark Structured Streaming + Spring Boot + React

[![Architecture](images/architecture.png)](images/architecture.png)

## 📌 Project Overview & What It Does

This project is an **end-to-end real-time Change Data Capture (CDC) and stream processing pipeline**. It captures row-level database modifications (Inserts, Updates, Deletes) from an OLTP source database in real-time without impacting database performance, streams them through Apache Kafka, processes and aggregates them using Apache Spark Structured Streaming, persists insights into an OLAP MySQL sink database, exposes them via a Spring Boot REST API, and visualizes live metrics on a React Dashboard with automated notifications.

### 🔄 End-to-End Data Flow

```
[ PostgreSQL / MySQL OLTP ] 
       │ (WAL / Binlog CDC)
       ▼
[ Debezium Connector ] 
       │ (JSON CDC Events)
       ▼
[ Apache Kafka Cluster ] 
       │ (Partitioned Topics)
       ▼
[ Apache Spark Structured Streaming ] ───► [ Python Notification Service ] (Email Alerts)
       │ (Stateful Windows & Aggregations)
       ▼
[ MySQL Serving DB ] 
       │ (Sink Aggregations)
       ▼
[ Spring Boot REST API ] 
       │ (JSON Endpoints)
       ▼
[ React Analytics Dashboard ] (Live Visual Graphs & KPIs)
```

---

## 🏗️ Technology Stack

| Layer | Technology | Purpose |
|---|---|---|
| **Source Database** | PostgreSQL / MySQL | Primary transactional (OLTP) database |
| **Change Data Capture** | Debezium (Kafka Connect) | Non-intrusive WAL/Binlog row-level change streaming |
| **Message Broker** | Apache Kafka & Zookeeper | Distributed, event-driven streaming platform |
| **Stream Processing** | Apache Spark (Structured Streaming) | Stateful streaming ETL, windowing, and aggregations |
| **Sink Database** | MySQL 8.x | OLAP storage for aggregated streaming metrics |
| **Backend API** | Spring Boot (Java 17, JPA, Hibernate) | RESTful API exposing analytics endpoints |
| **Frontend UI** | React, TypeScript, Chart.js / Recharts | Interactive real-time dashboard |
| **Alerting System** | Python (SMTP / Mailtrap) | Real-time event notifications on trigger conditions |
| **Containerization** | Docker & Docker Compose | Multi-container orchestration |

---

## 📁 Directory Structure

```text
.
├── Real-Time-App/
│   ├── Back-End/real-time-app/       # Spring Boot REST API Application
│   └── Front-End/statistics-dashboard/ # React TypeScript Dashboard
├── spark-consumer/
│   ├── spark-streaming-consumer.py   # PySpark Structured Streaming script
│   └── insert-data-postgresDb.py     # Script to populate initial OLTP dataset
├── mysql_storage/
│   └── insert_data.py                # Database helper and alert integration
├── notification_service/
│   └── send_notification.py          # Email alert trigger service
├── postgres-set-up/
│   └── set_up_mysql_db.sql           # Schema definition for PostgreSQL source
├── set-up-mysql-db/
│   └── set_up_mysql_db.sql           # Schema definition for MySQL sink DB
├── debezium-config.sh                # Debezium Connector registration script
├── docker-compose.yml                # Docker orchestration for Kafka, Zookeeper, Debezium, Postgres
├── images/                           # System architecture diagrams and screenshots
└── README.md                         # Project Documentation
```

---

## 📊 Key Features

- **Low-Latency Change Data Capture (CDC)**: Utilizes Debezium to stream transaction logs without hitting OLTP read locks or overhead.
- **Stateful Window Aggregations**: Spark Structured Streaming computes key metrics (e.g., Max Price per Brand, Phones count per SIM Type, Memory & Battery stats).
- **Fault-Tolerant Streaming**: Checkpointing and Write-Ahead Logging ensure stream recovery without data loss.
- **Idempotent Storage**: Guarantees exactly-once write semantics into the MySQL analytics sink.
- **Real-Time Alerting**: Sends instant email notifications when key threshold conditions are met.
- **Interactive UI**: Modern dashboard rendering real-time KPI metrics and comparative charts.

---

## 🚀 How to Run the Project

### 1. Prerequisite Software
- **Docker Desktop** (v4.x+)
- **Python 3.8+** & **PySpark**
- **Java JDK 17** & **Maven**
- **Node.js 16+** & **npm**

### 2. Start Infrastructure Services (Docker)
```bash
docker-compose up -d
```
*This starts Zookeeper, Kafka, PostgreSQL (source), Debezium Connect, and Kafka Control Center (`http://localhost:9021`).*

### 3. Register Debezium Connector
```bash
chmod +x debezium-config.sh
./debezium-config.sh
```

### 4. Run Spark Streaming Consumer
```bash
cd spark-consumer
python spark-streaming-consumer.py
```

### 5. Start Spring Boot Backend API
```bash
cd Real-Time-App/Back-End/real-time-app
mvn spring-boot:run
```

### 6. Start React Frontend Dashboard
```bash
cd Real-Time-App/Front-End/statistics-dashboard
npm install
npm start
```
*Access the React Dashboard at `http://localhost:3000`.*

---

## 🌐 Running Online (No Local Installation)

You can run this full project online in your browser using **GitHub Codespaces**:
1. Open repository: [`https://github.com/Hardikv07/Real-Time-Streaming-Pipeline`](https://github.com/Hardikv07/Real-Time-Streaming-Pipeline)
2. Click **`<> Code`** -> **`Codespaces`** -> **`Create codespace on main`**.
3. Execute `docker-compose up -d` directly inside the cloud browser terminal.
