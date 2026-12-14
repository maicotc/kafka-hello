package com.example.kafkahello.producer;

import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class CountProducer {

    private static final Logger log = LoggerFactory.getLogger(CountProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String topic;

    public CountProducer(KafkaTemplate<String, String> kafkaTemplate,
                         @Value("${app.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public int produce(String key, int numMessages) {
        AtomicInteger numProduced = new AtomicInteger();

        for (int i = 0; i<numMessages; i++) {
            String value = "{\"count\":%d}".formatted(i);
            log.info("Producing record: {} {}", key, value);

        kafkaTemplate.send(topic, key, value)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to deliver message: {}", ex.getMessage());
                    } else {
                        RecordMetadata meta = result.getRecordMetadata();
                        log.info("Produced message to: {} [partition {}] @ offset {}",
                                meta.topic(), meta.partition(), meta.offset());
                        numProduced.incrementAndGet();
                    }
                });
        }

        kafkaTemplate.flush();
        log.info("{} messages were produced to topic {}", numProduced.get(), topic);
        return numProduced.get();
    }
}