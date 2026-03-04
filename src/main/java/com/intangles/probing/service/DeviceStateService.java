package com.intangles.probing.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/**
 * Stores per-device probing state in Redis hashes with a 10-minute TTL.
 * When the key expires (device silent for 10 min), next event starts fresh as REALTIME.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class DeviceStateService {

    private static final Duration DEVICE_TTL = Duration.ofMinutes(10);
    private static final String KEY_PREFIX = "device:state:";
    private static final String FIELD_LANE = "currentLane";
    private static final String FIELD_LAST_TS = "lastEventTimestampMs";
    private static final String FIELD_CONSECUTIVE = "consecutiveClean";

    private final StringRedisTemplate redisTemplate;

    public String getCurrentLane(Long deviceId) {
        Object val = redisTemplate.opsForHash().get(key(deviceId), FIELD_LANE);
        return val != null ? val.toString() : "REALTIME";
    }

    public Instant getLastEventTimestamp(Long deviceId) {
        Object val = redisTemplate.opsForHash().get(key(deviceId), FIELD_LAST_TS);
        if (val == null) return null;
        return Instant.ofEpochMilli(Long.parseLong(val.toString()));
    }

    public int getConsecutiveClean(Long deviceId) {
        Object val = redisTemplate.opsForHash().get(key(deviceId), FIELD_CONSECUTIVE);
        if (val == null) return 0;
        return Integer.parseInt(val.toString());
    }

    public void updateState(Long deviceId, String lane, Instant lastEventTs, int consecutiveClean) {
        String k = key(deviceId);
        redisTemplate.opsForHash().putAll(k, Map.of(
                FIELD_LANE, lane,
                FIELD_LAST_TS, String.valueOf(lastEventTs.toEpochMilli()),
                FIELD_CONSECUTIVE, String.valueOf(consecutiveClean)
        ));
        redisTemplate.expire(k, DEVICE_TTL);
    }

    private String key(Long deviceId) {
        return KEY_PREFIX + deviceId;
    }
}
