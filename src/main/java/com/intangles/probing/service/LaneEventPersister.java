package com.intangles.probing.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.intangles.probing.model.QualifiedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.sql.Timestamp;

@Service
@RequiredArgsConstructor
@Slf4j
public class LaneEventPersister {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public void persist(QualifiedEvent event) {
        try {
            String pidJson = objectMapper.writeValueAsString(event.getPid());
            String pidValueJson = objectMapper.writeValueAsString(event.getPidValue());

            jdbcTemplate.update(
                    "INSERT INTO qualified_events " +
                            "(device_id, vehicle_id, source_id, pid, pid_value, " +
                            "event_timestamp, ingested_at, quality_lane, transmission_delay_ms, " +
                            "was_in_order, classified_at) " +
                            "VALUES (?,?,?,?::jsonb,?::jsonb,?,?,?,?,?,?)",
                    event.getDeviceId(),
                    event.getVehicleId(),
                    event.getSourceId(),
                    pidJson,
                    pidValueJson,
                    Timestamp.from(event.getEventTimestamp()),
                    Timestamp.from(event.getIngestedAt()),
                    event.getQualityLane(),
                    event.getTransmissionDelayMs(),
                    event.getWasInOrder(),
                    Timestamp.from(event.getClassifiedAt())
            );
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize PID fields for QualifiedEvent deviceId={}", event.getDeviceId(), e);
        }
    }
}
