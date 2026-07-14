# Real-Time Purchase Analytics Platform

> A real-time event-driven purchase analytics platform built with Spring Boot, Apache Kafka, Apache Spark Structured Streaming, OpenSearch, and Server-Sent Events (SSE).

![Java](https://img.shields.io/badge/Java-21-orange)
![Spring Boot](https://img.shields.io/badge/SpringBoot-3.x-brightgreen)
![Kafka](https://img.shields.io/badge/Kafka-Streaming-black)
![Spark](https://img.shields.io/badge/Apache%20Spark-Structured%20Streaming-orange)
![OpenSearch](https://img.shields.io/badge/OpenSearch-Search-blue)
![License](https://img.shields.io/badge/license-MIT-blue)

---

# Overview

This project demonstrates how to build a **real-time analytics pipeline** using an event-driven architecture.

Instead of querying transactional databases directly, purchase events are streamed through Kafka, processed by Apache Spark Structured Streaming, stored in OpenSearch, and delivered to web clients using Server-Sent Events (SSE).

The project showcases technologies commonly used in large-scale backend systems.

- Event-Driven Architecture
- Streaming Data Pipeline
- Near Real-Time Analytics
- Search Engine Integration
- Real-Time Dashboard

---

# Architecture

```text
                        +----------------------+
                        |      Web Browser     |
                        |   Dashboard (SSE)    |
                        +----------+-----------+
                                   ^
                                   |
                             Server-Sent Events
                                   |
                    +--------------+---------------+
                    |        Spring Boot API       |
                    |                              |
                    | REST API                     |
                    | Kafka Producer               |
                    | Kafka Consumer               |
                    | OpenSearch Query             |
                    +------+-----------------------+
                           |
                           |
                      Apache Kafka
                           |
                           v
            +-------------------------------+
            | Apache Spark Streaming Engine |
            |                               |
            | Aggregate Purchase Events     |
            | Product Ranking               |
            | Age Group Statistics          |
            +---------------+---------------+
                            |
                            |
                      OpenSearch Index
                            |
                            |
                  Product Ranking Documents

```

---

# Data Flow

```text
Client Purchase

        │

        ▼

Spring Boot REST API

        │

        ▼

MariaDB

        │

        ▼

Kafka Producer

        │

        ▼

Kafka Topic

        │

        ▼

Spark Structured Streaming

        │

        ▼

Aggregate Product Ranking

        │

        ▼

OpenSearch

        │

        ▼

Kafka Notification

        │

        ▼

Spring Kafka Consumer

        │

        ▼

Server-Sent Events

        │

        ▼

Dashboard Updates
```

---

# Technology Stack

| Layer | Technology |
|--------|------------|
| Language | Java |
| Framework | Spring Boot |
| Database | MariaDB |
| ORM | Spring Data JPA |
| Messaging | Apache Kafka |
| Streaming | Apache Spark Structured Streaming |
| Search Engine | OpenSearch |
| Frontend | HTML + JavaScript |
| Realtime Communication | Server-Sent Events |
| Build Tool | Maven |

---

# Project Structure

```
purchase-service

├── controller
├── service
├── repository
├── kafka
├── configuration
├── model
│
└── resources

spark-order-process

├── analytics
├── model
└── SparkMain
```

---

# Key Features

## Purchase API

- Create purchase orders
- Batch purchase support
- Transaction management
- Product validation

---

## Event Streaming

- Kafka Producer
- Kafka Consumer
- Asynchronous messaging
- Order-based partitioning

---

## Streaming Analytics

Apache Spark continuously processes purchase events and calculates:

- Product sales ranking
- Purchase quantity aggregation
- Age group statistics

---

## Search Layer

OpenSearch stores aggregated ranking data.

Spring Boot retrieves ranking results directly from OpenSearch instead of querying transactional databases.

---

## Real-Time Dashboard

The browser subscribes using Server-Sent Events.

Whenever Spark finishes processing a batch, clients receive updated ranking data automatically.

No page refresh is required.

---

# REST API

## Create Purchase

```
POST /api/purchases/add
```

## Get Product Ranking

```
GET /api/purchases/ageRank?ageGroup=20
```

## Subscribe Ranking

```
GET /api/purchases/ageRankStream?ageGroup=20
```

---

# Screenshots

## Dashboard

![Dashboard](doc/dashboard.png)
---

# Running the Project

## Requirements

- Java 21
- Maven
- Docker
- Kafka
- MariaDB
- OpenSearch
- Apache Spark

---

## Start Services

```bash
docker compose up -d
```

---

## Run Spring Boot

```bash
mvn spring-boot:run
```

---

## Run Spark

```bash
SparkMain
```

---

Open

```
http://localhost:8080
```

---

# Future Improvements

- Docker Compose for the entire platform
- Kubernetes deployment
- Prometheus + Grafana
- Distributed Tracing
- Redis cache
- CQRS architecture
- Apache Flink support
- Load testing
- GitHub Actions

---

# AI-assisted Development

This project was developed using AI-assisted software engineering practices.

AI was used to accelerate:

- Architecture brainstorming
- Spark Streaming implementation
- OpenSearch query design
- Refactoring
- Documentation generation

All architecture decisions, implementation, testing, validation, and code reviews were completed by the author.

---

# Disclaimer

This project is intended for learning and demonstration purposes.

Some configurations (such as SSL Trust-All) are simplified for local development and should **NOT** be used in production environments.

---

# License

MIT License
