package com.intangles.probing.service;

import com.intangles.probing.kafka.KafkaTopicConfig;
import com.intangles.probing.model.QualifiedEvent;
import com.intangles.probing.model.TelemetryEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;

@Service
@RequiredArgsConstructor
@Slf4j
public class QualityProbingService {

    private static final long FIVE_MINUTES_MS = Duration.ofMinutes(5).toMillis();
    private static final long THIRTY_MINUTES_MS = Duration.ofMinutes(30).toMillis();
    private static final int PROMOTION_THRESHOLD = 3;

    private final DeviceStateService deviceStateService;
    private final KafkaTemplate<Long, QualifiedEvent> qualifiedEventKafkaTemplate;

    @KafkaListener(
            topics = KafkaTopicConfig.ROUTED_EVENTS_TOPIC,
            groupId = "intangles-probing-group"
    )
    public void probeEvent(@Payload TelemetryEvent event) {
        Long deviceId = event.getDeviceId();
        if (deviceId == null) {
            log.warn("Skipping event with null deviceId");
            return;
        }

        Instant eventTs = event.getEventTimestamp();
        Instant ingestedAt = event.getIngestedAt();

        long transmissionDelayMs = Duration.between(eventTs, ingestedAt).toMillis();
        Instant lastTs = deviceStateService.getLastEventTimestamp(deviceId);
        boolean inOrder = (lastTs == null) || !eventTs.isBefore(lastTs);

        String eventQuality = classifyEvent(transmissionDelayMs, inOrder);

        String currentLane = deviceStateService.getCurrentLane(deviceId);
        int consecutiveClean = deviceStateService.getConsecutiveClean(deviceId);

        String newLane;
        int newConsecutive;

        int eventRank = laneRank(eventQuality);
        int currentRank = laneRank(currentLane);

        if (eventRank > currentRank) {
            // Event is better than current lane — need consecutive good events to promote
            newConsecutive = consecutiveClean + 1;
            if (newConsecutive >= PROMOTION_THRESHOLD) {
                newLane = eventQuality;
                newConsecutive = 0;
                log.info("deviceId={} PROMOTED {} -> {}", deviceId, currentLane, newLane);
            } else {
                newLane = currentLane;
            }
        } else if (eventRank < currentRank) {
            // Event is worse — demote immediately
            newLane = eventQuality;
            newConsecutive = 0;
            log.info("deviceId={} DEMOTED {} -> {}", deviceId, currentLane, newLane);
        } else {
            // Same quality as current lane
            newLane = currentLane;
            newConsecutive = 0;
        }

        deviceStateService.updateState(deviceId, newLane, eventTs, newConsecutive);

        QualifiedEvent qualified = QualifiedEvent.builder()
                .deviceId(deviceId)
                .vehicleId(event.getVehicleId())
                .sourceId(event.getSourceId())
                .pid(event.getPid())
                .pidValue(event.getPidValue())
                .eventTimestamp(eventTs)
                .ingestedAt(ingestedAt)
                .qualityLane(newLane)
                .transmissionDelayMs(transmissionDelayMs)
                .wasInOrder(inOrder)
                .classifiedAt(Instant.now())
                .build();

        String targetTopic = laneToTopic(newLane);
        qualifiedEventKafkaTemplate.send(targetTopic, deviceId, qualified)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to send QualifiedEvent deviceId={} to {}", deviceId, targetTopic, ex);
                    } else {
                        int partition = result.getRecordMetadata().partition();
                        log.info("Classified deviceId={} lane={} delay={}ms inOrder={} -> topic={} partition={}",
                                deviceId, newLane, transmissionDelayMs, inOrder, targetTopic, partition);
                    }
                });
    }

    private String classifyEvent(long delayMs, boolean inOrder) {
        if (!inOrder || delayMs >= THIRTY_MINUTES_MS) return "BAD";
        if (delayMs < FIVE_MINUTES_MS) return "REALTIME";
        return "GOOD";
    }

    /** Higher rank = better quality */
    private int laneRank(String lane) {
        return switch (lane) {
            case "REALTIME" -> 3;
            case "GOOD" -> 2;
            case "BAD" -> 1;
            default -> 0;
        };
    }

    private String laneToTopic(String lane) {
        return switch (lane) {
            case "REALTIME" -> KafkaTopicConfig.REALTIME_EVENTS_TOPIC;
            case "GOOD" -> KafkaTopicConfig.GOOD_EVENTS_TOPIC;
            default -> KafkaTopicConfig.BAD_EVENTS_TOPIC;
        };
    }
}
