package com.intangles.probing.kafka;

import com.intangles.probing.model.QualifiedEvent;
import com.intangles.probing.service.LaneEventPersister;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class LaneKafkaListeners {

    private final LaneEventPersister persister;

    @KafkaListener(
            topics = KafkaTopicConfig.REALTIME_EVENTS_TOPIC,
            groupId = "intangles-lane-realtime",
            containerFactory = "qualifiedEventListenerContainerFactory"
    )
    public void consumeRealtime(QualifiedEvent event) {
        persister.persist(event);
        log.debug("Persisted REALTIME event for deviceId={}", event.getDeviceId());
    }

    @KafkaListener(
            topics = KafkaTopicConfig.GOOD_EVENTS_TOPIC,
            groupId = "intangles-lane-good",
            containerFactory = "qualifiedEventListenerContainerFactory"
    )
    public void consumeGood(QualifiedEvent event) {
        persister.persist(event);
        log.debug("Persisted GOOD event for deviceId={}", event.getDeviceId());
    }

    @KafkaListener(
            topics = KafkaTopicConfig.BAD_EVENTS_TOPIC,
            groupId = "intangles-lane-bad",
            containerFactory = "qualifiedEventListenerContainerFactory"
    )
    public void consumeBad(QualifiedEvent event) {
        persister.persist(event);
        log.debug("Persisted BAD event for deviceId={}", event.getDeviceId());
    }
}
