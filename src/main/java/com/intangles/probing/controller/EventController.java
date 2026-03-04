package com.intangles.probing.controller;

import com.intangles.probing.model.TelemetryEvent;
import com.intangles.probing.service.EventIngestionService;
import com.intangles.probing.service.KafkaHealthService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/events")
@RequiredArgsConstructor
public class EventController {

    private final EventIngestionService eventIngestionService;
    private final KafkaHealthService kafkaHealthService;

    @PostMapping("/ingest")
    public ResponseEntity<Void> ingest(@RequestBody TelemetryEvent event) {
        eventIngestionService.ingest(event);
        return ResponseEntity.status(HttpStatus.ACCEPTED).build();
    }

    @PostMapping("/ingest/batch")
    public ResponseEntity<Map<String, Integer>> ingestBatch(@RequestBody List<TelemetryEvent> events) {
        int count = eventIngestionService.ingestBatch(events);
        return ResponseEntity.ok(Map.of("accepted", count));
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        return ResponseEntity.ok(kafkaHealthService.getHealth());
    }
}
