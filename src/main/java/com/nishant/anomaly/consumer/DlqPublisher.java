package com.nishant.anomaly.consumer;

import com.nishant.anomaly.model.Event;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Component
public class DlqPublisher {

    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final KafkaTemplate<String, Event> kafkaTemplate;

    @Value("${kafka.topics.dlq}")
    private String dlqTopic;

    public DlqPublisher(@Qualifier("eventKafkaTemplate") KafkaTemplate<String, Event> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publish(Event event, String reason) {
        String eventId = event != null ? event.getEventId() : null;
        String messageKey = eventId != null && !eventId.isBlank() ? eventId : "unknown-event";

        log.warn("Routing event {} to DLQ. Reason: {}", messageKey, reason);
        try {
            var result = kafkaTemplate.send(dlqTopic, messageKey, event)
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("Published to DLQ: event={}, offset={}",
                    messageKey, result.getRecordMetadata().offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing event to DLQ: " + messageKey, e);
        } catch (TimeoutException e) {
            throw new IllegalStateException("Timed out publishing event to DLQ: " + messageKey, e);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to publish event to DLQ: " + messageKey, e);
        }
    }
}
