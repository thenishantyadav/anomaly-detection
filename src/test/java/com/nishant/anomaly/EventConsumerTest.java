package com.nishant.anomaly;

import com.nishant.anomaly.consumer.DlqPublisher;
import com.nishant.anomaly.consumer.EventConsumer;
import com.nishant.anomaly.exception.InvalidEventException;
import com.nishant.anomaly.model.Event;
import com.nishant.anomaly.processor.AnomalyProcessor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class EventConsumerTest {

    @Mock
    AnomalyProcessor anomalyProcessor;

    @Mock
    DlqPublisher dlqPublisher;

    @Mock
    Acknowledgment acknowledgment;

    @InjectMocks
    EventConsumer eventConsumer;

    @Test
    @DisplayName("Successful batch is acknowledged")
    void successfulBatch_acknowledged() {
        Event first = buildEvent();
        Event second = buildEvent();
        List<ConsumerRecord<String, Event>> records = List.of(
                new ConsumerRecord<>("raw-events", 0, 1L, first.getEventId(), first),
                new ConsumerRecord<>("raw-events", 0, 2L, second.getEventId(), second)
        );

        eventConsumer.consume(records, acknowledgment, List.of(0, 0), List.of(1L, 2L));

        verify(anomalyProcessor).process(first);
        verify(anomalyProcessor).process(second);
        verify(acknowledgment).acknowledge();
    }

    @Test
    @DisplayName("Invalid event is sent to DLQ and batch still commits")
    void invalidEvent_sentToDlq() {
        Event invalid = buildEvent();
        Event valid = buildEvent();
        List<ConsumerRecord<String, Event>> records = List.of(
                new ConsumerRecord<>("raw-events", 0, 1L, invalid.getEventId(), invalid),
                new ConsumerRecord<>("raw-events", 0, 2L, valid.getEventId(), valid)
        );

        doThrow(new InvalidEventException("serviceId is required")).when(anomalyProcessor).process(invalid);
        doNothing().when(dlqPublisher).publish(invalid, "serviceId is required");

        eventConsumer.consume(records, acknowledgment, List.of(0, 0), List.of(1L, 2L));

        verify(dlqPublisher).publish(invalid, "serviceId is required");
        verify(anomalyProcessor).process(valid);
        verify(acknowledgment).acknowledge();
    }

    @Test
    @DisplayName("Transient processing failure stops the batch and skips ack")
    void processingFailure_retriesBatch() {
        Event event = buildEvent();
        List<ConsumerRecord<String, Event>> records = List.of(
                new ConsumerRecord<>("raw-events", 0, 1L, event.getEventId(), event)
        );

        doThrow(new IllegalStateException("Elasticsearch unavailable")).when(anomalyProcessor).process(event);

        assertThrows(IllegalStateException.class,
                () -> eventConsumer.consume(records, acknowledgment, List.of(0), List.of(1L)));

        verify(acknowledgment, never()).acknowledge();
    }

    @Test
    @DisplayName("DLQ failure stops the batch and skips ack")
    void dlqFailure_retriesBatch() {
        Event invalid = buildEvent();
        List<ConsumerRecord<String, Event>> records = List.of(
                new ConsumerRecord<>("raw-events", 0, 1L, invalid.getEventId(), invalid)
        );

        doThrow(new InvalidEventException("serviceId is required")).when(anomalyProcessor).process(invalid);
        doThrow(new IllegalStateException("Kafka unavailable")).when(dlqPublisher)
                .publish(invalid, "serviceId is required");

        assertThrows(IllegalStateException.class,
                () -> eventConsumer.consume(records, acknowledgment, List.of(0), List.of(1L)));

        verify(acknowledgment, never()).acknowledge();
    }

    private Event buildEvent() {
        return Event.builder()
                .eventId(UUID.randomUUID().toString())
                .serviceId("payment-service")
                .endpoint("/api/pay")
                .latencyMs(100)
                .errorRate(0.01)
                .statusCode(200)
                .timestamp(Instant.now())
                .build();
    }
}
