package com.nishant.anomaly;

import com.nishant.anomaly.exception.InvalidEventException;
import com.nishant.anomaly.model.Anomaly;
import com.nishant.anomaly.model.Event;
import com.nishant.anomaly.processor.AnomalyProcessor;
import com.nishant.anomaly.producer.AnomalyPublisher;
import com.nishant.anomaly.ratelimiter.RedisRateLimiter;
import com.nishant.anomaly.service.AnomalyIndexService;
import com.nishant.anomaly.service.StatisticsService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AnomalyProcessorTest {

    @Mock
    StatisticsService statisticsService;

    @Mock
    AnomalyIndexService anomalyIndexService;

    @Mock
    AnomalyPublisher anomalyPublisher;

    @Mock
    RedisRateLimiter rateLimiter;

    @InjectMocks
    AnomalyProcessor processor;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(processor, "zScoreThreshold", 3.0);
        ReflectionTestUtils.setField(processor, "errorRateThreshold", 0.05);
        ReflectionTestUtils.setField(processor, "latencyThreshold", 2000L);
    }

    private Event buildEvent(long latencyMs, double errorRate) {
        return Event.builder()
                .eventId(UUID.randomUUID().toString())
                .serviceId("payment-service")
                .endpoint("/api/pay")
                .latencyMs(latencyMs)
                .errorRate(errorRate)
                .statusCode(200)
                .timestamp(Instant.now())
                .build();
    }

    @Test
    @DisplayName("Normal event indexes raw event and updates stats")
    void normalEvent_noAnomalyDetected() {
        when(rateLimiter.isAllowed(anyString())).thenReturn(true);
        when(statisticsService.computeZScore(anyString(), anyLong())).thenReturn(1.5);

        processor.process(buildEvent(100, 0.01));

        verify(anomalyIndexService, times(1)).indexEvent(any());
        verify(anomalyIndexService, never()).indexAnomaly(any());
        verify(anomalyPublisher, never()).publish(any());
        verify(statisticsService).updateStats("payment-service", 100L);
    }

    @Test
    @DisplayName("Z-score outlier is indexed and published")
    void highZScore_anomalyDetected() {
        when(rateLimiter.isAllowed(anyString())).thenReturn(true);
        when(statisticsService.computeZScore(anyString(), anyLong())).thenReturn(4.5);

        processor.process(buildEvent(500, 0.01));

        verify(anomalyIndexService).indexAnomaly(any());
        verify(anomalyPublisher).publish(any());
    }

    @Test
    @DisplayName("High error rate is indexed and published")
    void highErrorRate_anomalyDetected() {
        when(rateLimiter.isAllowed(anyString())).thenReturn(true);
        when(statisticsService.computeZScore(anyString(), anyLong())).thenReturn(0.5);

        processor.process(buildEvent(100, 0.15));

        verify(anomalyIndexService).indexAnomaly(any());
        verify(anomalyPublisher).publish(any());
    }

    @Test
    @DisplayName("High latency is indexed and published")
    void highLatency_anomalyDetected() {
        when(rateLimiter.isAllowed(anyString())).thenReturn(true);
        when(statisticsService.computeZScore(anyString(), anyLong())).thenReturn(0.5);

        processor.process(buildEvent(5000, 0.01));

        verify(anomalyIndexService).indexAnomaly(any());
        verify(anomalyPublisher).publish(any());
    }

    @Test
    @DisplayName("Rate limited event is dropped before indexing")
    void rateLimited_eventDropped() {
        when(rateLimiter.isAllowed(anyString())).thenReturn(false);

        processor.process(buildEvent(100, 0.01));

        verify(anomalyIndexService, never()).indexEvent(any());
        verify(anomalyIndexService, never()).indexAnomaly(any());
        verify(anomalyPublisher, never()).publish(any());
        verify(statisticsService, never()).updateStats(anyString(), anyLong());
    }

    @Test
    @DisplayName("Invalid event is rejected before processing")
    void invalidEvent_rejected() {
        Event invalidEvent = buildEvent(100, 0.01);
        invalidEvent.setServiceId(null);

        assertThrows(InvalidEventException.class, () -> processor.process(invalidEvent));

        verifyNoInteractions(rateLimiter, anomalyIndexService, anomalyPublisher);
    }
}
