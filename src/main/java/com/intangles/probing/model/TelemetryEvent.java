package com.intangles.probing.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TelemetryEvent {

    private Long deviceId;
    private String vehicleId;
    private String sourceId;   // "GEOTAB" or "UPS"
    private List<String> pid;
    private List<Double> pidValue;
    private Instant eventTimestamp;
    private Instant ingestedAt; // set server-side on receipt
}
