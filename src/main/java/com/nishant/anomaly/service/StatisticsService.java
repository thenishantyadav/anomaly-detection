package com.nishant.anomaly.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class StatisticsService {

    private static final DefaultRedisScript<List> SNAPSHOT_SCRIPT = new DefaultRedisScript<>(
            """
                    local base = KEYS[1]
                    local count = redis.call("GET", base .. ":count") or ""
                    local mean = redis.call("GET", base .. ":mean") or ""
                    local m2 = redis.call("GET", base .. ":m2") or ""
                    return {count, mean, m2}
                    """,
            List.class
    );

    private static final DefaultRedisScript<List> UPDATE_SCRIPT = new DefaultRedisScript<>(
            """
                    local base = KEYS[1]
                    local latency = tonumber(ARGV[1])
                    local count_key = base .. ":count"
                    local mean_key = base .. ":mean"
                    local m2_key = base .. ":m2"

                    local count = tonumber(redis.call("GET", count_key) or "0")
                    local mean = tonumber(redis.call("GET", mean_key) or "0")
                    local m2 = tonumber(redis.call("GET", m2_key) or "0")

                    count = count + 1
                    local delta = latency - mean
                    mean = mean + (delta / count)
                    local delta2 = latency - mean
                    m2 = m2 + (delta * delta2)

                    redis.call("SET", count_key, tostring(count))
                    redis.call("SET", mean_key, tostring(mean))
                    redis.call("SET", m2_key, tostring(m2))

                    return {tostring(count), tostring(mean), tostring(m2)}
                    """,
            List.class
    );

    private final StringRedisTemplate redisTemplate;

    public double computeZScore(String serviceId, long latencyMs) {
        List<?> snapshot = redisTemplate.execute(
                SNAPSHOT_SCRIPT,
                Collections.singletonList("stats:" + serviceId)
        );

        if (snapshot == null || snapshot.size() < 3) {
            return 0.0;
        }

        String countStr = asString(snapshot.get(0));
        if (countStr == null || countStr.isBlank()) {
            return 0.0;
        }

        long count = Long.parseLong(countStr);
        if (count < 30) {
            return 0.0;
        }

        String meanStr = asString(snapshot.get(1));
        String m2Str = asString(snapshot.get(2));
        if (meanStr == null || meanStr.isBlank() || m2Str == null || m2Str.isBlank()) {
            return 0.0;
        }

        double mean = Double.parseDouble(meanStr);
        double m2 = Double.parseDouble(m2Str);
        double variance = m2 / count;
        double stddev = Math.sqrt(variance);

        if (stddev == 0.0) {
            return 0.0;
        }
        return (latencyMs - mean) / stddev;
    }

    public void updateStats(String serviceId, long latencyMs) {
        List<?> updated = redisTemplate.execute(
                UPDATE_SCRIPT,
                Collections.singletonList("stats:" + serviceId),
                String.valueOf(latencyMs)
        );
        if (updated == null || updated.size() < 3) {
            throw new IllegalStateException("Failed to update rolling statistics for service " + serviceId);
        }
    }

    private String asString(Object value) {
        return value == null ? null : value.toString();
    }
}
