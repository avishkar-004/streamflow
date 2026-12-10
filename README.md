# StreamFlow — Distributed Event Streaming Platform

**StreamFlow** is a Kafka-inspired event streaming platform developed in Java. It explores how distributed messaging systems handle message storage, network communication, producers, consumers, and event processing.

The project focuses on understanding the internal design of an event streaming system through practical implementation.

## Key Features

### Message Storage
- Append-only log-based message storage.
- Topic and partition organization.
- Offset-based message retrieval.
- Sparse indexing for message lookup.
- Memory-mapped file I/O.

### Networking
- TCP-based broker communication using Netty.
- Binary message protocol.
- Producer and consumer client components.
- Message batching to reduce network overhead.
- GZIP compression support.

### Consumer Groups
- Consumer group coordination components.
- Partition assignment and message consumption.
- Offset management and commits.
- Initial support for consumer coordination and rebalancing.

### Administration and Monitoring
- Spring Boot-based REST API.
- Topic and broker management endpoints.
- Broker health information.
- Prometheus metrics integration.
- Grafana monitoring configuration.

### Containerization
- Dockerfiles for application components.
- Docker Compose configuration for running the services and monitoring stack.

## Architecture

```text
              Producer Applications
                       |
                       v
                StreamFlow Client
                       |
                 Netty TCP Layer
                       |
                       v
                StreamFlow Broker
                       |
          +------------+------------+
          |            |            |
          v            v            v
       Topics       Consumer     Replication
     & Partitions    Groups       Components
          |
          v
      Log Storage
          |
          v
    Offset Indexing

                       |
                       v
              Spring Boot Admin API
                       |
                Prometheus Metrics
                       |
                       v
                   Grafana
```

## Technology Stack

| Area | Technology |
|---|---|
| Language | Java 17 |
| Build Tool | Maven |
| Networking | Netty |
| Backend API | Spring Boot |
| Monitoring | Prometheus, Grafana |
| Storage | File-based append-only logs |
| Containerization | Docker, Docker Compose |
| Testing | JUnit / Maven tests |

## Project Structure

```text
streamflow/
├── admin/                  # Spring Boot administration API
├── broker/                 # Broker implementation
│   ├── storage/            # Log and partition storage
│   ├── replication/        # Replication components
│   ├── coordinator/        # Consumer group coordination
│   └── server/             # Netty TCP server
├── client/                 # Producer and consumer clients
├── common/                 # Shared models and protocols
├── monitoring/             # Monitoring configuration
├── docs/                   # Project documentation
├── Dockerfile.admin
├── Dockerfile.broker
├── docker-compose.yml
├── pom.xml
└── README.md
```

## Getting Started

### Prerequisites

- Java 17 or higher
- Maven 3.8+
- Docker and Docker Compose (optional)

### Clone the Repository

```bash
git clone https://github.com/avishkar-004/streamflow.git
cd streamflow
```

### Build the Project

```bash
mvn clean install
```

### Run the Broker

```bash
java -jar broker/target/streamflow-broker-1.0.0-SNAPSHOT.jar \
  --broker-id 0 \
  --host localhost \
  --port 9092 \
  --data-dir ./data
```

### Run the Admin API

```bash
java -jar admin/target/streamflow-admin-1.0.0-SNAPSHOT.jar
```

Access the Swagger UI:

```text
http://localhost:8080/api/swagger-ui.html
```

### Run with Docker Compose

```bash
docker-compose up -d
```

To stop the services:

```bash
docker-compose down
```

Check the Docker Compose configuration for the services and ports enabled in your environment.

## Producer Example

```java
StreamFlowProducer producer =
    new StreamFlowProducer("localhost", 9092);

producer.connect();

RecordMetadata metadata =
    producer.send("orders", "user-123", "Order created");

System.out.println("Message offset: " + metadata.offset());

producer.close();
```

## Consumer Example

```java
StreamFlowConsumer consumer =
    new StreamFlowConsumer(
        "localhost",
        9092,
        "analytics-group"
    );

consumer.connect();
consumer.subscribe("orders", 0);

List<Message> messages = consumer.poll(100);

for (Message message : messages) {
    System.out.println("Received: " + message.getValue());
}

consumer.commitSync();
consumer.close();
```

## Administration API

The administration API provides endpoints for managing and inspecting the broker.

Example requests:

```bash
# List topics
curl http://localhost:8080/api/topics

# Check broker health
curl http://localhost:8080/api/broker/health

# Get broker information
curl http://localhost:8080/api/broker/info

# View Prometheus metrics
curl http://localhost:8080/api/actuator/prometheus
```

## Testing

Run the test suite:

```bash
mvn test
```

Run the performance benchmark:

```bash
cd client
mvn test -Dtest=PerformanceBenchmark
```

Benchmark tests are intended to evaluate producer throughput, consumer throughput, message latency, and batching behavior.

## Current Limitations

StreamFlow is an educational project and is not intended to be a production replacement for Apache Kafka.

Some areas still require further development:

- Multi-broker replication is not fully implemented.
- Leader election is basic and does not implement complete Raft consensus.
- Consumer group information and coordination have partially mocked components.
- Authentication and authorization are not implemented.
- Compression support currently focuses on GZIP.
- Exactly-once message processing is not implemented.

## Future Improvements

- Complete multi-broker cluster support.
- Improve replication and leader election.
- Implement reliable consumer group rebalancing.
- Add authentication and authorization.
- Support message transactions and stronger delivery guarantees.
- Add schema management and stream processing capabilities.
- Improve fault-tolerance and integration testing.

## Learning Objectives

This project explores:

- Distributed messaging architectures.
- TCP networking and asynchronous I/O.
- Log-based storage systems.
- Producer-consumer communication.
- Consumer group coordination.
- Replication and fault tolerance.
- Monitoring and service administration.

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.

---

**Author:** [Avishkar Pawar](https://github.com/avishkar-004)
