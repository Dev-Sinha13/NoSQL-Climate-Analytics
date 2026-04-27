# 🌡️ NoSQL Climate Analytics

[![Python](https://img.shields.io/badge/Python-3.8%2B-blue.svg?logo=python&logoColor=white)](https://www.python.org/)
[![Cassandra](https://img.shields.io/badge/Database-Apache%20Cassandra-1287B1.svg?logo=apachecassandra&logoColor=white)](https://cassandra.apache.org/)
[![gRPC](https://img.shields.io/badge/RPC-gRPC-244c5a.svg?logo=google&logoColor=white)](https://grpc.io/)
[![Docker](https://img.shields.io/badge/Ecosystem-Docker-2496ED.svg?logo=docker&logoColor=white)](https://www.docker.com/)

> An enterprise backend pipeline integrating a masterless NoSQL distributed datastore with a high-throughput gRPC application layer. Designed specifically to aggregate immense historical climate telemetry reported across geographic monitoring stations.

## 📖 Overview

Traditional relational databases often buckle under the sheer write-volume of continuous telemetry points gathered from global sensors. Apache Cassandra, a wide-column NoSQL database, was built exactly for this high-velocity, append-heavy telemetry model.

This project implements a multi-node Cassandra ring optimized for time-series atmospheric data. To securely isolate clients from direct database exposure, a custom gRPC server layer interacts with Cassandra natively over the CQL (Cassandra Query Language) protocol, allowing clients to push anomalies or request historical aggregations entirely via compressed Protocol Buffers.

## ✨ Key Features

- **High-Velocity Ingestion:** Handles bulk writes seamlessly by natively spreading partition keys across the NoSQL ring.
- **Optimized Columnar Access:** Aggregating thousands of historical temperature points occurs rapidly through optimized schema clustering keys designed for time-series iteration.
- **Secure gRPC Intermediary:** External applications only communicate via generated RPC binaries, eliminating SQL-injection vulnerabilities and hiding the backend cluster topology.
- **Decentralized Architecture:** Utilizing the Cassandra masterless framework ensures there is no single point of failure in the telemetry datastore.

## 🏗️ Technical Architecture

- **Cassandra Cluster (`cassandra.sh`)**: The core schema definition script utilizing `cqlsh` to establish the keyspaces, replication factors, and optimal table structures suited for wide-column bounds.
- **gRPC API (`station.proto`)**: Defines the high-speed contract for interacting with station analytics.
- **Processing Layer (`server.py`)**: Sits between incoming client payloads and the CQL driver, mapping operations directly into the partition spaces.

## 🚀 Getting Started

### Prerequisites

- **Python 3.8+**
- **Docker Compose**
- `pip install grpcio grpcio-tools cassandra-driver`

### Setup & Deployment

1. **Boot Core Database**
   ```bash
   docker-compose up -d
   ```

2. **Initialize Schema Partitions**
   Execute the schema definition to build keyspaces natively inside the master container.
   ```bash
   ./cassandra.sh
   ```

3. **Launch Application Gateway**
   Starts the gRPC service bridging external clients into the secure NoSQL boundary.
   ```bash
   cd src/ && python server.py
   ```

## 🛠️ Service Interactions

Interact natively with the dataset through the provided client toolings inside `src/`.

* **Batch Push Record:** `/ClientRecordTemps.py`
  * Serializes thermal anomalies and batches them asynchronously to the server.
* **Aggregate Reporting:** `/ClientStationMax.py`
  * Requests threshold calculations (highest detected temperatures).
* **Metadata Queries:** `/ClientStationName.py`
  * Fast string-based indexing metadata lookup.

## 📂 Project Structure

```text
.
├── Dockerfile                  # Application layer dependency environment
├── docker-compose.yml          # Cassandra cluster mapping
├── cassandra.sh                # CQL schema initialization commands
├── src/                        # 
│   ├── server.py               # Gateway API running Cassandra drivers
│   ├── station.proto           # Network contract
│   ├── Client*.py              # Native gRPC clients
│   └── weather.parquet         # Local ingestion block 
└── README.md
```
