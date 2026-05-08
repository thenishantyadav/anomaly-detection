package com.nishant.anomaly.producer;

import com.nishant.anomaly.model.Anomaly;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Component
public class AnomalyPublisher {

    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final KafkaTemplate<String, Anomaly> kafkaTemplate;

    @Value("${kafka.topics.anomalies}")
    private String anomaliesTopic;

    public AnomalyPublisher(@Qualifier("anomalyKafkaTemplate") KafkaTemplate<String, Anomaly> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publish(Anomaly anomaly) {
        String anomalyId = anomaly.getAnomalyId();

        try {
            var result = kafkaTemplate.send(anomaliesTopic, anomalyId, anomaly)
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("Published anomaly event: id={}, offset={}",
                    anomalyId, result.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing anomaly: " + anomalyId, e);
        } catch (TimeoutException e) {
            throw new IllegalStateException("Timed out publishing anomaly: " + anomalyId, e);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to publish anomaly: " + anomalyId, e);
        }
    }
}
