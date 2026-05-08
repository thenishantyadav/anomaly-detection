package com.nishant.anomaly.processor;

import com.nishant.anomaly.exception.InvalidEventException;
import com.nishant.anomaly.model.Anomaly;
import com.nishant.anomaly.model.Event;
import com.nishant.anomaly.producer.AnomalyPublisher;
import com.nishant.anomaly.ratelimiter.RedisRateLimiter;
import com.nishant.anomaly.service.AnomalyIndexService;
import com.nishant.anomaly.service.StatisticsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.time.Instant;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class AnomalyProcessor {

    private final StatisticsService statisticsService;
    private final AnomalyIndexService anomalyIndexService;
    private final AnomalyPublisher anomalyPublisher;
    private final RedisRateLimiter rateLimiter;

    @Value("${anomaly.threshold.z-score}")
    private double zScoreThreshold;

    @Value("${anomaly.threshold.error-rate}")
    private double errorRateThreshold;

    @Value("${anomaly.threshold.latency-p99-ms}")
    private long latencyThreshold;

    public void process(Event event) {
        validate(event);

        String rateLimitKey = "events:" + event.getServiceId();
        if (!rateLimiter.isAllowed(rateLimitKey)) {
            log.warn("Rate limit exceeded for service {}. Event {} dropped.", event.getServiceId(), event.getEventId());
            return;
        }

        anomalyIndexService.indexEvent(event);

        double zScore = statisticsService.computeZScore(event.getServiceId(), event.getLatencyMs());
        if (Math.abs(zScore) > zScoreThreshold) {
            recordAnomaly(
                    event,
                    Anomaly.AnomalyType.STATISTICAL_OUTLIER,
                    zScore,
                    zScoreThreshold,
                    String.format("Latency Z-score %.2f exceeded threshold %.1f for service %s",
                            zScore, zScoreThreshold, event.getServiceId())
            );
            log.warn("ANOMALY DETECTED [Z-SCORE]: service={}, zScore={}", event.getServiceId(), zScore);
        }

        if (event.getErrorRate() > errorRateThreshold) {
            recordAnomaly(
                    event,
                    Anomaly.AnomalyType.HIGH_ERROR_RATE,
                    event.getErrorRate(),
                    errorRateThreshold,
                    String.format("Error rate %.1f%% exceeded %.1f%% threshold",
                            event.getErrorRate() * 100, errorRateThreshold * 100)
            );
        }

        if (event.getLatencyMs() > latencyThreshold) {
            recordAnomaly(
                    event,
                    Anomaly.AnomalyType.HIGH_LATENCY,
                    event.getLatencyMs(),
                    latencyThreshold,
                    String.format("Latency %dms exceeded %dms p99 threshold",
                            event.getLatencyMs(), latencyThreshold)
            );
        }

        statisticsService.updateStats(event.getServiceId(), event.getLatencyMs());
    }

    private void validate(Event event) {
        if (event == null) {
            throw new InvalidEventException("Event payload is required");
        }
        if (!StringUtils.hasText(event.getEventId())) {
            throw new InvalidEventException("eventId is required");
        }
        if (!StringUtils.hasText(event.getServiceId())) {
            throw new InvalidEventException("serviceId is required");
        }
        if (event.getLatencyMs() < 0) {
            throw new InvalidEventException("latencyMs must be greater than or equal to 0");
        }
        if (event.getErrorRate() < 0.0 || event.getErrorRate() > 1.0) {
            throw new InvalidEventException("errorRate must be between 0.0 and 1.0");
        }
        if (event.getTimestamp() == null) {
            throw new InvalidEventException("timestamp is required");
        }
    }

    private void recordAnomaly(
            Event event,
            Anomaly.AnomalyType type,
            double score,
            double threshold,
            String description
    ) {
        Anomaly anomaly = Anomaly.builder()
                .anomalyId(buildAnomalyId(event, type))
                .serviceId(event.getServiceId())
                .type(type)
                .score(score)
                .threshold(threshold)
                .description(description)
                .sourceEventId(event.getEventId())
                .detectedAt(Instant.now())
                .build();
        anomalyIndexService.indexAnomaly(anomaly);
        anomalyPublisher.publish(anomaly);
    }

    private String buildAnomalyId(Event event, Anomaly.AnomalyType type) {
        if (StringUtils.hasText(event.getEventId())) {
            return event.getEventId() + ":" + type.name();
        }
        return UUID.randomUUID().toString();
    }
}
