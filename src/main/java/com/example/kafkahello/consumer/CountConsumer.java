package com.example.kafkahello.consumer;

import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import tools.jackson.databind.json.JsonMapper;

@Component
public class CountConsumer {
    private static final Logger log = LoggerFactory.getLogger(CountConsumer.class);

    private final JsonMapper jsonMapper;
    private final AtomicInteger totalCount = new AtomicInteger();

    public CountConsumer(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    @KafkaListener(topics = "${app.topic}")
    public void consume(ConsumerRecord<String, String> record) {
        int count = jsonMapper.readTree(record.value()).get("count").asInt();
        int total = totalCount.addAndGet(count);

        log.info("Consumed record with key {} and value {} (partition {}, offset {}), and updated total count to {}",
                record.key(), record.value(), record.partition(), record.offset(), total);
    }
}