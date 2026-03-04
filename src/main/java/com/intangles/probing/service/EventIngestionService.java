package com.intangles.probing.service;

import com.intangles.probing.kafka.KafkaTopicConfig;
import com.intangles.probing.model.TelemetryEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutionException;

@Service
@RequiredArgsConstructor
@Slf4j
public class EventIngestionService {

    private final KafkaTemplate<Long, TelemetryEvent> kafkaTemplate;

    public void ingest(TelemetryEvent event) {
        if (event.getDeviceId() == null) {
            throw new IllegalArgumentException("deviceId is required");
        }
        event.setIngestedAt(Instant.now());
        kafkaTemplate.send(KafkaTopicConfig.RAW_EVENTS_TOPIC, event.getDeviceId(), event);
    }

    public int ingestBatch(List<TelemetryEvent> events) {
        Instant now = Instant.now();
        for (TelemetryEvent event : events) {
            if (event.getDeviceId() == null) continue;
            event.setIngestedAt(now);
            kafkaTemplate.send(KafkaTopicConfig.RAW_EVENTS_TOPIC, event.getDeviceId(), event);
        }
        return events.size();
    }
}
