# Kafka with Go

A clean, production-ready implementation of Kafka producer and consumer patterns in Go using the [Confluent Kafka Go SDK](https://github.com/confluentinc/confluent-kafka-go).

## Features

* **Producer** — Send messages with synchronous and asynchronous delivery
* **Consumer** — Subscribe to topics with consumer group support
* **Dockerized Kafka** — Single-command environment setup
* **Makefile Automation** — Simplified build and run processes
* **Structured Logging** — Using Logrus for clear, formatted logs
* **Clean Architecture** — Well-organized code with separation of concerns (`cmd/`, `internal/`)

## Quick Start

### Prerequisites

Make sure you have the following installed:

* Go 1.21+
* Docker & Docker Compose
* Make

### Run Locally

#### 1. Start Kafka

Start the Kafka environment using Docker Compose:

```bash
docker compose -f kafka.yaml up -d
```

#### 2. Build and Run the Application

Use the Makefile to build the application:

```bash
make app
```

## Makefile Commands

The available Makefile commands are:

```bash
make app
```

Build and run the application.

> Add additional Makefile commands here, such as `make build`, `make test`, `make clean`, or `make kafka`, if they are available in your project.

## Project Structure

```text
.
├── cmd/
│   └── ...
├── internal/
│   └── ...
├── kafka.yaml
├── Makefile
├── go.mod
└── README.md
```

## Stopping Kafka

To stop the Kafka environment:

```bash
docker compose -f kafka.yaml down
```

## Technology Stack

* **Go**
* **Apache Kafka**
* **Confluent Kafka Go SDK**
* **Docker / Docker Compose**
* **Logrus**
* **Make**
