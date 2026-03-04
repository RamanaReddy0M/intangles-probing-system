package com.intangles.probing.service;

import com.intangles.probing.kafka.KafkaTopicConfig;
import com.intangles.probing.model.TelemetryEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;


@Service
@RequiredArgsConstructor
@Slf4j
public class EventRoutingService {

    private final KafkaTemplate<Long, TelemetryEvent> kafkaTemplate;

    @KafkaListener(topics = KafkaTopicConfig.RAW_EVENTS_TOPIC, groupId = "${spring.kafka.consumer.group-id}")
    public void routeFromRaw(@Payload TelemetryEvent event) {
        Long deviceId = event.getDeviceId();
        if (deviceId == null) {
            log.warn("Skipping event with null deviceId");
            return;
        }

        String targetTopic = KafkaTopicConfig.ROUTED_EVENTS_TOPIC;

        kafkaTemplate.send(targetTopic, deviceId, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to route deviceId={} to topic={}", deviceId, targetTopic, ex);
                    } else {
                        int partition = result != null && result.getRecordMetadata() != null
                                ? result.getRecordMetadata().partition() : -1;
                        log.info("Routed deviceId={} to topic={} partition={}", deviceId, targetTopic, partition);
                    }
                });
    }
}
