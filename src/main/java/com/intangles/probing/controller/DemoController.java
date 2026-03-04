package com.intangles.probing.controller;

import com.intangles.probing.demo.DemoDataGenerator;
import com.intangles.probing.demo.DemoGenerateResult;
import com.intangles.probing.kafka.KafkaTopicConfig;
import com.intangles.probing.model.TelemetryEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/demo")
@RequiredArgsConstructor
@Slf4j
public class DemoController {

    private final DemoDataGenerator demoDataGenerator;
    private final KafkaTemplate<Long, TelemetryEvent> kafkaTemplate;

    @GetMapping("/preview")
    public ResponseEntity<DemoGenerateResult> preview() {
        DemoGenerateResult result = demoDataGenerator.generateAll();
        return ResponseEntity.ok(result);
    }

    @PostMapping("/generate")
    public ResponseEntity<DemoGenerateResult> generate() {
        DemoGenerateResult result = demoDataGenerator.generateAll();
        for (DemoGenerateResult.EventWithDelay ew : result.getEvents()) {
            TelemetryEvent event = ew.getEvent();
            Long deviceId = event.getDeviceId();
            kafkaTemplate.send(KafkaTopicConfig.RAW_EVENTS_TOPIC, deviceId, event);
            log.info("Generated deviceId={} eventTs={} ingestedAt={} delaySeconds={}",
                    deviceId, event.getEventTimestamp(), event.getIngestedAt(), ew.getDelaySeconds());
        }
        return ResponseEntity.ok(result);
    }
}
