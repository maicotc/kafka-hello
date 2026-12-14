package com.example.kafkahello.api;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.example.kafkahello.producer.CountProducer;

@RestController
public class ProduceController {
    private final CountProducer producer;

    public ProduceController(CountProducer producer) {
        this.producer = producer;
    }

    @PostMapping("/produce")
    public String produce(@RequestParam(defaultValue = "alice") String key,
                          @RequestParam(defaultValue = "10") int n) {
        int produced = producer.produce(key, n);
        return "%d messages were produced (key=%s)".formatted(produced, key);
    }
}