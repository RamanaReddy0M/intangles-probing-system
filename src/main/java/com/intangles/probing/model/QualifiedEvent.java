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
public class QualifiedEvent {

    private Long deviceId;
    private String vehicleId;
    private String sourceId;
    private List<String> pid;
    private List<Double> pidValue;
    private Instant eventTimestamp;
    private Instant ingestedAt;

    private String qualityLane;       // REALTIME, GOOD, BAD
    private Long transmissionDelayMs;
    private Boolean wasInOrder;
    private Instant classifiedAt;
}

