package com.nishant.anomaly;

import com.nishant.anomaly.ratelimiter.RedisRateLimiter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RedisRateLimiterTest {

    @Mock
    StringRedisTemplate redisTemplate;

    @InjectMocks
    RedisRateLimiter rateLimiter;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(rateLimiter, "windowSeconds", 60);
        ReflectionTestUtils.setField(rateLimiter, "maxRequests", 10000);
    }

    @Test
    @DisplayName("Rate limiter uses epoch seconds for windowing")
    void usesEpochSeconds() {
        when(redisTemplate.execute(
                any(DefaultRedisScript.class),
                anyList(),
                any(),
                any(),
                any()
        )).thenReturn(1L);

        rateLimiter.isAllowed("events:payment-service");

        ArgumentCaptor<String> timeCaptor = ArgumentCaptor.forClass(String.class);
        verify(redisTemplate).execute(
                any(DefaultRedisScript.class),
                eq(List.of("events:payment-service")),
                eq("60"),
                eq("10000"),
                timeCaptor.capture()
        );

        long epochValue = Long.parseLong(timeCaptor.getValue());
        assertTrue(epochValue < 10_000_000_000L);
    }
}
