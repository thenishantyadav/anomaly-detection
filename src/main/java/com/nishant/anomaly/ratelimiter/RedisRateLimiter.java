package com.nishant.anomaly.ratelimiter;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Collections;

@Slf4j
@Component
@RequiredArgsConstructor
public class RedisRateLimiter {

    private final StringRedisTemplate redisTemplate;

    @Value("${rate-limiter.window-seconds}")
    private int windowSeconds;

    @Value("${rate-limiter.max-requests}")
    private int maxRequests;

    private static final String RATE_LIMIT_SCRIPT = """
            local key = KEYS[1]
            local window = tonumber(ARGV[1])
            local max_requests = tonumber(ARGV[2])
            local current_time = tonumber(ARGV[3])

            local window_key = key .. ":" .. math.floor(current_time / window)

            local count = redis.call("INCR", window_key)
            if count == 1 then
                redis.call("EXPIRE", window_key, window * 2)
            end

            if count > max_requests then
                return 0
            end
            return 1
            """;

    private final DefaultRedisScript<Long> script = new DefaultRedisScript<>(RATE_LIMIT_SCRIPT, Long.class);

    public boolean isAllowed(String key) {
        try {
            Long result = redisTemplate.execute(
                    script,
                    Collections.singletonList(key),
                    String.valueOf(windowSeconds),
                    String.valueOf(maxRequests),
                    String.valueOf(Instant.now().getEpochSecond())
            );
            return result != null && result == 1L;
        } catch (Exception e) {
            log.error("Rate limiter Redis call failed for key {}. Failing open.", key, e);
            return true;
        }
    }
}
