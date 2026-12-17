# kafka-hello

A minimal **Spring Boot + Apache Kafka** application that produces and consumes messages in the same process.

A REST endpoint publishes `n` JSON messages (`{"count": i}`) with a given key to the `hello-counts` topic. A `@KafkaListener` in the same app consumes them and keeps a running total: 10 messages add up to 0 + 1 + … + 9 = **45**.

It is a learning project: a Java/Spring port of a small .NET Kafka producer/consumer example, built to explore the core Kafka concepts behind event-driven architecture.

## How it works

```mermaid
flowchart LR
    client(["HTTP client<br/>curl / PowerShell"])

    subgraph producer["kafka-hello · producer side"]
        ctrl["ProduceController<br/>POST /produce"]
        prod["CountProducer<br/>KafkaTemplate"]
    end

    subgraph topic["Kafka · topic hello-counts"]
        p0["partition 0<br/>offsets 0..9"]
        p1["partition 1<br/>(empty)"]
        p2["partition 2<br/>(empty)"]
    end

    subgraph consumer["kafka-hello · consumer side"]
        cons["CountConsumer<br/>@KafkaListener<br/>group: kafka-hello-group"]
    end

    offsets[("Kafka · __consumer_offsets<br/>kafka-hello-group → p0: 10")]

    client -- "POST /produce?key=alice&n=10" --> ctrl
    ctrl --> prod
    prod -- "send(key, value)<br/>hash(key) → partition" --> p0
    p0 -- "poll()" --> cons
    cons -. "commit offset" .-> offsets
```

1. **Startup:** Spring creates the `hello-counts` topic (3 partitions) if it does not exist, and the listener joins the consumer group `kafka-hello-group`.
2. **Produce:** each `POST /produce` sends `n` records with the same key. The key decides the partition, so all of them land on the same one.
3. **Consume:** the listener polls the partition, adds up the `count` field, and commits the next offset, so a restart resumes where it stopped.

## Tech stack

| | |
|---|---|
| Language | Java 25 |
| Framework | Spring Boot 4.2 (Spring MVC, Spring for Apache Kafka 4.2) |
| Kafka client | kafka-clients 4.4 |
| JSON | Jackson 3 (`JsonMapper`) |
| Broker | Apache Kafka 4.4 (`apache/kafka` image, KRaft) |
| UI | Kafka UI (`kafbat/kafka-ui`) |
| Build | Maven Wrapper |

## Project structure

```
src/main/java/com/example/kafkahello/
├── KafkaHelloApplication.java     # Spring Boot entry point
├── api/ProduceController.java     # POST /produce
├── config/TopicConfig.java        # declares the hello-counts topic (3 partitions)
├── consumer/CountConsumer.java    # @KafkaListener that sums the counts
└── producer/CountProducer.java    # KafkaTemplate send + delivery callback + flush
src/main/resources/application.yml # port, Kafka and topic settings
docker-compose.yml                 # Kafka (KRaft) + Kafka UI
```

## Running locally

**Requirements:** JDK 25 and Docker. Maven is not needed; the project ships with the Maven Wrapper.

1. Start Kafka and Kafka UI:

   ```bash
   docker compose up -d
   ```

2. Run the app:

   ```bash
   ./mvnw spring-boot:run        # macOS / Linux
   .\mvnw.cmd spring-boot:run    # Windows
   ```

3. Produce 10 messages:

   ```bash
   curl -X POST "http://localhost:8081/produce?key=alice&n=10"
   ```

   ```powershell
   Invoke-RestMethod -Method Post "http://localhost:8081/produce?key=alice&n=10"
   ```

   Response: `10 messages were produced (key=alice)`. On a fresh topic, the logs show:

   ```
   Produced message to: hello-counts [partition 0] @ offset 0
   ...
   10 messages were produced to topic hello-counts
   Consumed record with key alice and value {"count":0} (partition 0, offset 0), and updated total count to 0
   ...
   Consumed record with key alice and value {"count":9} (partition 0, offset 9), and updated total count to 45
   ```

4. Inspect it in Kafka UI at <http://localhost:8090>, or from the command line:

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic hello-counts
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group kafka-hello-group
   ```

5. Stop everything: `docker compose stop` keeps the data. `docker compose down` removes the container, and the messages and offsets with it, since the compose file has no volume.

### Configuration

| Property | Environment variable | Default |
|---|---|---|
| `server.port` | `SERVER_PORT` | `8081` |
| `spring.kafka.bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `spring.kafka.consumer.group-id` | `CONSUMER_GROUP` | `kafka-hello-group` |
| `app.topic` | `APP_TOPIC` | `hello-counts` |
