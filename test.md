# Real-Time Streaming Pipeline: Comprehensive Project Guide & Interview Preparation

---

## 📌 Part 1: What The Project Does (Detailed Overview)

### Executive Summary
This project is an **Enterprise-Grade Real-Time Data Pipeline** designed to capture, process, aggregate, and visualize database changes as they happen in real-time. Instead of performing traditional batch processing (which runs every few hours/overnight), this architecture streams every single row insert, update, or delete in **sub-second latency**.

### Step-by-Step End-to-End Pipeline Workflow

1. **Source Database (OLTP - PostgreSQL / MySQL)**:
   - Transactions occur (e.g., new smartphone inventory added, prices modified, stock updated).
   - Writes are committed directly to the database Write-Ahead Log (WAL) or Binary Log (Binlog).

2. **Change Data Capture (Debezium / Kafka Connect)**:
   - Debezium monitors the WAL/Binlog directly at the storage layer without running `SELECT` queries on the database.
   - It converts every modification into a structured **CDC Event Envelope** containing `before`, `after`, operation type (`op`: `c` for create, `u` for update, `d` for delete), and timestamp (`ts_ms`).

3. **Message Streaming (Apache Kafka & Zookeeper)**:
   - Debezium publishes CDC events to Kafka topics (e.g., `dbserver1.public.smartphones`).
   - Kafka stores these events in partitioned, immutable, ordered logs, guaranteeing per-entity ordering using Primary Keys.

4. **Stream Processing Engine (Apache Spark Structured Streaming)**:
   - PySpark consumes the Kafka topics continuously.
   - It parses JSON envelopes, filters deleted records, and applies **windowed aggregations**:
     - *Max Price per Brand*
     - *Phone Count per SIM Type*
     - *Max Battery & Screen Size Stats*
     - *Summary Metrics*
   - Spark uses **watermarking** to handle out-of-order/late data and maintains streaming state across restarts using **checkpoints**.

5. **Real-Time Notification Service (Python)**:
   - Monitors streaming criteria (e.g., price anomalies or stock changes) and triggers email notifications via SMTP.

6. **Sink Database (OLAP - MySQL)**:
   - Spark writes aggregated results idempotently (UPSERT/MERGE) into dedicated analytics tables in MySQL.

7. **Backend REST API (Spring Boot - Java 17, JPA)**:
   - Exposes RESTful API endpoints (`/api/v1/statistics/...`) to fetch real-time analytics data stored in MySQL.

8. **User Interface (React + TypeScript + Chart.js)**:
   - Fetches API data and renders real-time visual dashboards featuring KPI summary metrics, horizontal bar charts, and histograms.

---

## 📄 Part 2: Complete Project README Documentation

```markdown
# Real-Time Streaming Pipeline: Debezium CDC + Kafka + Spark + Spring Boot + React

This is a production-ready end-to-end Change Data Capture (CDC) and stream processing platform.

## 🏗️ Architecture Diagram

```mermaid
flowchart LR
    subgraph Source [OLTP Layer]
        DB[(PostgreSQL / MySQL)]
    end

    subgraph Streaming [Event Streaming Layer]
        DC[Debezium Kafka Connect]
        KF[Apache Kafka Cluster]
    end

    subgraph Compute [Stream Processing Layer]
        SP[Spark Structured Streaming]
        NT[Python Notification Service]
    end

    subgraph Analytics [Serving Layer]
        MY[(MySQL Sink DB)]
        SB[Spring Boot REST API]
        UI[React Dashboard UI]
    end

    DB -->|WAL / Binlog| DC
    DC -->|CDC Events| KF
    KF -->|Stream Consumption| SP
    SP -.->|Trigger Alert| NT
    SP -->|Idempotent Upsert| MY
    MY -->|JDBC Queries| SB
    SB -->|JSON REST API| UI
```

## 🛠️ Tech Stack & Dependencies

- **Databases**: PostgreSQL (OLTP Source), MySQL 8.x (OLAP Sink)
- **CDC / Streaming**: Debezium 2.x, Apache Kafka, Apache Zookeeper
- **Processing**: PySpark 3.3+ (Structured Streaming)
- **Backend API**: Spring Boot 3.x, Java 17, Spring Data JPA, Maven
- **Frontend Dashboard**: React 18, TypeScript, Axios, Chart.js
- **Notification**: Python 3.8+ (SMTP / Mailtrap Integration)
- **Orchestration**: Docker & Docker Compose

## 🚀 Environment Setup & Execution

### 1. Launch Infrastructure via Docker
```bash
docker-compose up -d
```
Verify containers:
- Kafka Control Center: `http://localhost:9021`
- Debezium REST API: `http://localhost:8083`

### 2. Register Debezium Connector
```bash
./debezium-config.sh
```

### 3. Start PySpark Streaming Consumer
```bash
cd spark-consumer
python spark-streaming-consumer.py
```

### 4. Start Spring Boot REST Service
```bash
cd Real-Time-App/Back-End/real-time-app
mvn spring-boot:run
```

### 5. Launch React UI Dashboard
```bash
cd Real-Time-App/Front-End/statistics-dashboard
npm install && npm start
```
Open `http://localhost:3000` in your web browser.
```

---

## ❓ Part 3: Potential Technical & Interview / Viva Questions (with Answers)

### Category A: System Architecture & CDC Core Concepts

#### Q1: What is Change Data Capture (CDC), and why is it preferred over periodic SQL polling?
**Answer:**
Change Data Capture (CDC) is a technique that observes and extracts every row-level mutation (INSERT, UPDATE, DELETE) directly from a database's transaction log (WAL in Postgres, Binlog in MySQL).
- **Dual-write / Polling drawbacks**: SQL polling (`SELECT * FROM table WHERE updated_at > last_poll`) puts heavy CPU/IO load on the database, misses hard deletes, cannot capture intermediate updates between polls, and introduces high latency.
- **CDC advantages**: Non-intrusive (reads log asynchronously without read locks), captures intermediate states and hard deletes, and operates with sub-second latency.

#### Q2: What is the purpose of having Apache Kafka between Debezium and Spark? Why not send data directly from Debezium to Spark?
**Answer:**
Kafka acts as a **decoupled, durable buffer (event log)** between ingestion and processing:
1. **Backpressure & Spike Protection**: If Spark slows down or restarts, Kafka buffers incoming database events safely without dropping messages or overloading the database.
2. **Replayability**: Kafka retains events according to retention policy, allowing Spark to re-process historical streams if business logic changes or if system recovery is needed.
3. **Multiple Consumers**: Other services (e.g., Search indexing, Audit logging, Notification service) can consume the same CDC stream independently without querying the database again.

---

### Category B: Debezium & Database Transaction Logs

#### Q3: How does Debezium read database changes without causing query locks?
**Answer:**
Debezium operates as a Kafka Connect plugin that connects to the database transaction log interface (PostgreSQL Logical Replication / `pgoutput` via WAL, or MySQL Binlog). It streams raw binary log events asynchronously outside the database query executor, ensuring zero lock contention on active tables.

#### Q4: What does a standard Debezium CDC event envelope look like?
**Answer:**
A typical Debezium JSON payload contains two main sections: `before` and `after`, along with `op` and `source` metadata.
```json
{
  "before": {"id": 10, "price": 1000.0},
  "after": {"id": 10, "price": 1200.0},
  "op": "u",
  "ts_ms": 1692345600000,
  "source": {"db": "smartphones", "table": "smartphones"}
}
```
- `op`: `c` = Create/Insert, `u` = Update, `d` = Delete, `r` = Read (Snapshot).
- For `d` (Delete), `after` is `null` and `before` holds the deleted record state.

#### Q5: How does Debezium handle initial database snapshotting vs continuous streaming?
**Answer:**
When a connector starts for the first time:
1. It performs an **initial snapshot** by reading existing table data to populate Kafka topics with initial `op: "r"` (read) events.
2. Once the snapshot finishes, it records the exact log position (LSN / Binlog filename & position) and seamlessly switches to **continuous streaming** mode.

---

### Category C: Apache Kafka & Messaging Fundamentals

#### Q6: How do we guarantee message ordering in Kafka for database row updates?
**Answer:**
Kafka guarantees message ordering **within a single partition**. By configuring Debezium to use the primary key of the table (e.g., `id`) as the Kafka message key, all CDC events for a specific row ID are routed to the exact same Kafka partition, ensuring strict sequential processing downstream.

#### Q7: What are Kafka Consumer Groups and how are offsets managed?
**Answer:**
A Consumer Group is a group of consumers working together to process data from Kafka topics. Each consumer is assigned specific partitions. Spark tracks its consumer group offset (position in topic) via checkpointing, enabling exact continuation after any system crash or restart.

---

### Category D: Apache Spark Structured Streaming

#### Q8: Why did you choose Spark Structured Streaming over legacy DStreams or pure batch processing?
**Answer:**
Spark Structured Streaming builds on top of the Spark SQL engine, treating streaming data as an **unbounded append-only table**.
Key advantages:
- **Catalyst Optimizer**: Optimizes execution plans automatically.
- **Unified API**: Uses identical DataFrame/Dataset APIs for batch and streaming.
- **Stateful Windowing & Watermarking**: Built-in support for processing time and event time windows with automatic late data cleanup.

#### Q9: What is Watermarking in Spark Structured Streaming?
**Answer:**
Watermarking defines how late data can arrive before it is dropped by the streaming engine.
For example, `.withWatermark("timestamp", "10 minutes")` tells Spark:
"Maintain state for windowed aggregations for up to 10 minutes behind the highest event time seen so far. Ignore any events older than 10 minutes to prevent unbounded memory growth."

#### Q10: How does Spark ensure fault tolerance and exact state recovery?
**Answer:**
Spark uses **Checkpointing** and **Write-Ahead Logs (WAL)**:
- At regular intervals, Spark saves the state store and stream metadata (offsets) to persistent storage (`checkpoint_spark` directory).
- If the Spark job crashes, it reloads the last valid checkpoint and resumes from the exact Kafka offset, preventing duplicate processing or lost state.

---

### Category E: Storage & End-to-End Exactly-Once Semantics

#### Q11: How is Exactly-Once Processing achieved across the entire pipeline?
**Answer:**
Exactly-Once requires end-to-end coordination across 3 layers:
1. **Source (Debezium)**: Reads WAL/Binlog reliably and stores offsets in Kafka.
2. **Engine (Spark)**: Uses idempotent reads, checkpointing, and deterministic windowing.
3. **Sink (MySQL)**: Uses **Idempotent Writes / Upserts** (`INSERT INTO ... ON DUPLICATE KEY UPDATE` or `MERGE`). Re-executing a batch overwrites existing rows with identical state instead of creating duplicates.

#### Q12: What is the difference between OLTP (Postgres/MySQL source) and OLAP (MySQL sink) in this architecture?
**Answer:**
- **OLTP (Source)**: Optimized for fast, transactional row-based read/write operations (e.g., user checkouts, inventory edits).
- **OLAP (Sink)**: Stores aggregated, pre-calculated metrics (e.g., Max price per brand, summary statistics) optimized for analytical reporting and dashboard queries.

---

### Category F: Full-Stack & Integration (Spring Boot & React)

#### Q13: How does the Spring Boot backend interact with the MySQL sink database?
**Answer:**
Spring Boot uses **Spring Data JPA / Hibernate** to map database tables (`max_price_per_brand`, `statistics_summary`, etc.) to Java Entity models. Repositories expose finder methods, Service classes encapsulate business logic, and `@RestController` components expose JSON endpoints for the frontend.

#### Q14: How does the React Frontend handle real-time UI updates?
**Answer:**
The React frontend uses custom hooks (`useEffect`) and polling/Axios requests against Spring Boot API endpoints. State variables (`useState`) trigger component re-renders to dynamically update Chart.js bar graphs and KPI cards.

---

### Category G: Scalability, Edge Cases & Troubleshooting

#### Q15: How would you scale this pipeline if traffic increased from 1,000 to 500,000 events per second?
**Answer:**
1. **Kafka Layer**: Increase the number of topic partitions and scale the Kafka broker cluster.
2. **Spark Layer**: Increase Spark worker nodes / executors; partitions will be distributed evenly across workers.
3. **Sink Layer**: Partition or shard the MySQL sink database, or use a distributed OLAP engine like ClickHouse / Apache Pinot.

#### Q16: What happens if the MySQL sink database goes down temporarily while Spark is running?
**Answer:**
Spark Structured Streaming retry policies will throw a connection exception and fail the current micro-batch execution. Because Spark has not committed the checkpoint offset for that batch, when MySQL comes back online, Spark re-executes the batch from the last uncommitted offset without data loss.
