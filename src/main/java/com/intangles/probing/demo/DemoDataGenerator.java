package com.intangles.probing.demo;

import com.intangles.probing.model.TelemetryEvent;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

import static java.time.temporal.ChronoUnit.MINUTES;
import static java.time.temporal.ChronoUnit.SECONDS;

@Service
public class DemoDataGenerator {

    private static final int EVENTS_PER_DEVICE = 10;
    private static final int SECONDS_BETWEEN_EVENTS = 30;

    // PID code -> (min, max) for value range
    private static final Map<String, double[]> PID_RANGES = Map.of(
            "010C", new double[]{800, 3200},   // RPM
            "010D", new double[]{0, 110},       // Speed kph
            "0105", new double[]{70, 105},      // Coolant °C
            "012F", new double[]{20, 95},       // Fuel %
            "0142", new double[]{13.5, 14.5}    // Voltage V
    );
    private static final List<String> PID_CODES = List.of("010C", "010D", "0105", "012F", "0142");

    private static final String[] SOURCES = {"GEOTAB", "UPS"};

    public DemoGenerateResult generateAll() {
        Instant now = Instant.now();
        Instant sessionStart = now.minus(5, MINUTES);
        List<DemoGenerateResult.EventWithDelay> allEvents = new ArrayList<>();
        List<Long> realtimeDelaysSec = new ArrayList<>();
        List<Double> goodDelaysMin = new ArrayList<>();
        List<Double> badDelaysMin = new ArrayList<>();

        for (int deviceId = 1; deviceId <= 10; deviceId++) {
            String vehicleId = String.format("SN-%03d-P", deviceId);
            if (deviceId <= 6) {
                List<DemoGenerateResult.EventWithDelay> re = generateRealtime(deviceId, vehicleId, sessionStart, now);
                allEvents.addAll(re);
                re.forEach(e -> realtimeDelaysSec.add(e.getDelaySeconds()));
            } else if (deviceId <= 8) {
                List<DemoGenerateResult.EventWithDelay> ge = generateGood(deviceId, vehicleId, sessionStart);
                allEvents.addAll(ge);
                ge.forEach(e -> goodDelaysMin.add(e.getDelaySeconds() / 60.0));
            } else {
                List<DemoGenerateResult.EventWithDelay> be = generateBad(deviceId, vehicleId, sessionStart);
                allEvents.addAll(be);
                be.forEach(e -> badDelaysMin.add(e.getDelaySeconds() / 60.0));
            }
        }

        double avgRealtimeSec = realtimeDelaysSec.isEmpty() ? 0 : realtimeDelaysSec.stream().mapToLong(Long::longValue).average().orElse(0);
        double avgGoodMin = goodDelaysMin.isEmpty() ? 0 : goodDelaysMin.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        double avgBadMin = badDelaysMin.isEmpty() ? 0 : badDelaysMin.stream().mapToDouble(Double::doubleValue).average().orElse(0);

        return DemoGenerateResult.builder()
                .generatedAt(now)
                .totalEvents(allEvents.size())
                .summary(DemoGenerateResult.Summary.builder()
                        .realtime(DemoGenerateResult.RealtimeSummary.builder()
                                .deviceIds(new int[]{1, 2, 3, 4, 5, 6})
                                .avgDelaySeconds(Math.round(avgRealtimeSec * 10) / 10.0)
                                .build())
                        .good(DemoGenerateResult.GoodSummary.builder()
                                .deviceIds(new int[]{7, 8})
                                .avgDelayMinutes(Math.round(avgGoodMin * 10) / 10.0)
                                .build())
                        .bad(DemoGenerateResult.BadSummary.builder()
                                .deviceIds(new int[]{9, 10})
                                .avgDelayMinutes(Math.round(avgBadMin * 10) / 10.0)
                                .outOfOrder(true)
                                .build())
                        .build())
                .events(allEvents)
                .build();
    }

    private List<DemoGenerateResult.EventWithDelay> generateRealtime(long deviceId, String vehicleId, Instant sessionStart, Instant now) {
        List<DemoGenerateResult.EventWithDelay> list = new ArrayList<>();
        ThreadLocalRandom r = ThreadLocalRandom.current();
        for (int i = 0; i < EVENTS_PER_DEVICE; i++) {
            Instant eventTs = sessionStart.plus((long) i * SECONDS_BETWEEN_EVENTS, SECONDS);
            int delaySec = 2 + r.nextInt(7); // 2-8 seconds
            Instant ingestedAt = eventTs.plus(delaySec, SECONDS);
            TelemetryEvent event = buildEvent(deviceId, vehicleId, i, eventTs, ingestedAt);
            long delaySeconds = ChronoUnit.SECONDS.between(eventTs, ingestedAt);
            list.add(DemoGenerateResult.EventWithDelay.builder().event(event).delaySeconds(delaySeconds).build());
        }
        return list;
    }

    private List<DemoGenerateResult.EventWithDelay> generateGood(long deviceId, String vehicleId, Instant sessionStart) {
        List<DemoGenerateResult.EventWithDelay> list = new ArrayList<>();
        ThreadLocalRandom r = ThreadLocalRandom.current();
        for (int i = 0; i < EVENTS_PER_DEVICE; i++) {
            Instant eventTs = sessionStart.plus((long) i * SECONDS_BETWEEN_EVENTS, SECONDS);
            int delayMin = 5 + r.nextInt(20); // 5-24 minutes
            Instant ingestedAt = eventTs.plus(delayMin, MINUTES);
            TelemetryEvent event = buildEvent(deviceId, vehicleId, i, eventTs, ingestedAt);
            long delaySeconds = ChronoUnit.SECONDS.between(eventTs, ingestedAt);
            list.add(DemoGenerateResult.EventWithDelay.builder().event(event).delaySeconds(delaySeconds).build());
        }
        return list;
    }

    private List<DemoGenerateResult.EventWithDelay> generateBad(long deviceId, String vehicleId, Instant sessionStart) {
        // Generate in order first
        List<DemoGenerateResult.EventWithDelay> list = new ArrayList<>();
        ThreadLocalRandom r = ThreadLocalRandom.current();
        for (int i = 0; i < EVENTS_PER_DEVICE; i++) {
            Instant eventTs = sessionStart.plus((long) i * SECONDS_BETWEEN_EVENTS, SECONDS);
            int delayMin = 30 + r.nextInt(16); // 30-45 minutes
            Instant ingestedAt = eventTs.plus(delayMin, MINUTES);
            TelemetryEvent event = buildEvent(deviceId, vehicleId, i, eventTs, ingestedAt);
            long delaySeconds = ChronoUnit.SECONDS.between(eventTs, ingestedAt);
            list.add(DemoGenerateResult.EventWithDelay.builder().event(event).delaySeconds(delaySeconds).build());
        }
        Collections.shuffle(list);
        return list;
    }

    private TelemetryEvent buildEvent(long deviceId, String vehicleId, int eventIndex, Instant eventTimestamp, Instant ingestedAt) {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        String sourceId = SOURCES[eventIndex % 2];
        int pidCount = 2 + r.nextInt(2); // 2 or 3 PIDs
        List<String> shuffledPids = new ArrayList<>(PID_CODES);
        Collections.shuffle(shuffledPids);
        List<String> pid = shuffledPids.subList(0, pidCount);
        List<Double> pidValue = pid.stream()
                .map(code -> {
                    double[] range = PID_RANGES.get(code);
                    double v = range[0] + (range[1] - range[0]) * r.nextDouble();
                    return Math.round(v * 10) / 10.0;
                })
                .collect(Collectors.toList());
        return TelemetryEvent.builder()
                .deviceId(deviceId)
                .vehicleId(vehicleId)
                .sourceId(sourceId)
                .pid(pid)
                .pidValue(pidValue)
                .eventTimestamp(eventTimestamp)
                .ingestedAt(ingestedAt)
                .build();
    }
}
