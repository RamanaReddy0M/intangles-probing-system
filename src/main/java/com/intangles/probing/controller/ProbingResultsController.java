package com.intangles.probing.controller;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/v1/probing")
@RequiredArgsConstructor
public class ProbingResultsController {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    @GetMapping("/events")
    public List<DeviceEventDto> listEvents(
            @RequestParam(value = "deviceId", required = false) Long deviceId,
            @RequestParam(value = "lane", required = false) String lane) {

        StringBuilder sql = new StringBuilder(
                "SELECT device_id, vehicle_id, source_id, pid, pid_value, quality_lane, transmission_delay_ms, " +
                "was_in_order, event_timestamp, ingested_at, classified_at FROM qualified_events");

        List<Object> params = new ArrayList<>();
        List<String> conditions = new ArrayList<>();

        if (deviceId != null) {
            conditions.add("device_id = ?");
            params.add(deviceId);
        }
        if (lane != null && !lane.isBlank()) {
            conditions.add("quality_lane = ?");
            params.add(lane.toUpperCase());
        }
        if (!conditions.isEmpty()) {
            sql.append(" WHERE ").append(String.join(" AND ", conditions));
        }
        sql.append(" ORDER BY event_timestamp DESC");

        return jdbcTemplate.query(sql.toString(), params.toArray(), new DeviceEventRowMapper());
    }

    @GetMapping("/results")
    public List<DeviceEventDto> results(@RequestParam("deviceId") long deviceId) {
        return jdbcTemplate.query(
                "SELECT device_id, vehicle_id, source_id, pid, pid_value, quality_lane, transmission_delay_ms, " +
                        "was_in_order, event_timestamp, ingested_at, classified_at " +
                        "FROM qualified_events WHERE device_id = ? ORDER BY event_timestamp DESC",
                new Object[]{deviceId},
                new DeviceEventRowMapper()
        );
    }

    @GetMapping("/summary")
    public Map<String, Object> summary() {
        Map<String, Long> laneCounts = jdbcTemplate.query(
                        "SELECT quality_lane, COUNT(*) AS cnt FROM qualified_events GROUP BY quality_lane",
                        (rs, rowNum) -> Map.entry(rs.getString("quality_lane"), rs.getLong("cnt")))
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

        Long totalDevices = jdbcTemplate.queryForObject(
                "SELECT COUNT(DISTINCT device_id) FROM qualified_events",
                Long.class);

        List<DeviceSummaryDto> deviceBreakdown = jdbcTemplate.query(
                "SELECT DISTINCT ON (device_id) device_id, quality_lane, " +
                        "COUNT(*) OVER (PARTITION BY device_id) AS event_count " +
                        "FROM qualified_events " +
                        "ORDER BY device_id, classified_at DESC",
                (rs, rowNum) -> new DeviceSummaryDto(
                        rs.getLong("device_id"),
                        rs.getString("quality_lane"),
                        rs.getLong("event_count"))
        );

        return Map.of(
                "realtime", laneCounts.getOrDefault("REALTIME", 0L),
                "good", laneCounts.getOrDefault("GOOD", 0L),
                "bad", laneCounts.getOrDefault("BAD", 0L),
                "totalDevices", totalDevices != null ? totalDevices : 0L,
                "deviceBreakdown", deviceBreakdown
        );
    }

    public record DeviceEventDto(
            long deviceId,
            String vehicleId,
            String sourceId,
            List<String> pid,
            List<Double> pidValue,
            String qualityLane,
            long transmissionDelayMs,
            boolean wasInOrder,
            OffsetDateTime eventTimestamp,
            OffsetDateTime ingestedAt,
            OffsetDateTime classifiedAt
    ) {}

    public record DeviceSummaryDto(
            long deviceId,
            String lane,
            long eventCount
    ) {}

    private class DeviceEventRowMapper implements RowMapper<DeviceEventDto> {
        @Override
        public DeviceEventDto mapRow(ResultSet rs, int rowNum) throws SQLException {
            return new DeviceEventDto(
                    rs.getLong("device_id"),
                    rs.getString("vehicle_id"),
                    rs.getString("source_id"),
                    parseJsonList(rs.getString("pid"), new TypeReference<List<String>>() {}),
                    parseJsonList(rs.getString("pid_value"), new TypeReference<List<Double>>() {}),
                    rs.getString("quality_lane"),
                    rs.getLong("transmission_delay_ms"),
                    rs.getBoolean("was_in_order"),
                    rs.getObject("event_timestamp", OffsetDateTime.class),
                    rs.getObject("ingested_at", OffsetDateTime.class),
                    rs.getObject("classified_at", OffsetDateTime.class)
            );
        }
    }

    private <T> T parseJsonList(String json, TypeReference<T> typeRef) {
        if (json == null) return null;
        try {
            return objectMapper.readValue(json, typeRef);
        } catch (Exception e) {
            return null;
        }
    }
}

