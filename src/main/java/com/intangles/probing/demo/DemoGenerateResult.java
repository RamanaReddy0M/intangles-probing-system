package com.intangles.probing.demo;

import com.intangles.probing.model.TelemetryEvent;
import lombok.Builder;
import lombok.Data;

import java.time.Instant;
import java.util.List;

@Data
@Builder
public class DemoGenerateResult {

    private Instant generatedAt;
    private int totalEvents;
    private Summary summary;
    private List<EventWithDelay> events;

    @Data
    @Builder
    public static class Summary {
        private RealtimeSummary realtime;
        private GoodSummary good;
        private BadSummary bad;
    }

    @Data
    @Builder
    public static class RealtimeSummary {
        private int[] deviceIds;
        private double avgDelaySeconds;
    }

    @Data
    @Builder
    public static class GoodSummary {
        private int[] deviceIds;
        private double avgDelayMinutes;
    }

    @Data
    @Builder
    public static class BadSummary {
        private int[] deviceIds;
        private double avgDelayMinutes;
        private boolean outOfOrder;
    }

    @Data
    @Builder
    public static class EventWithDelay {
        private TelemetryEvent event;
        private long delaySeconds;
    }
}
