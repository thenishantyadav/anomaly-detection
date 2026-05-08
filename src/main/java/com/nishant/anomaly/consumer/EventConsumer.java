package com.nishant.anomaly.consumer;

import com.nishant.anomaly.exception.InvalidEventException;
import com.nishant.anomaly.model.Event;
import com.nishant.anomaly.processor.AnomalyProcessor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class EventConsumer {

    private final AnomalyProcessor anomalyProcessor;
    private final DlqPublisher dlqPublisher;

    @KafkaListener(
            topics = "${kafka.topics.events}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void consume(
            List<ConsumerRecord<String, Event>> records,
            Acknowledgment ack,
            @Header(KafkaHeaders.RECEIVED_PARTITION) List<Integer> partitions,
            @Header(KafkaHeaders.OFFSET) List<Long> offsets
    ) {
        log.info("Received batch of {} events from partitions {}", records.size(), partitions);

        for (ConsumerRecord<String, Event> record : records) {
            try {
                anomalyProcessor.process(record.value());
            } catch (InvalidEventException e) {
                log.warn("Invalid event [partition={}, offset={}]. Routing to DLQ. Reason: {}",
                        record.partition(), record.offset(), e.getMessage());
                dlqPublisher.publish(record.value(), e.getMessage());
            } catch (Exception e) {
                log.error("Processing failed for event [partition={}, offset={}]. Batch will be retried.",
                        record.partition(), record.offset(), e);
                throw e;
            }
        }

        ack.acknowledge();
        if (!offsets.isEmpty()) {
            log.debug("Committed offsets for batch. Last offset: {}", offsets.get(offsets.size() - 1));
        }
    }
}
