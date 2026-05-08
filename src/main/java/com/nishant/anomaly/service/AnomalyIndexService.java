package com.nishant.anomaly.service;

import com.nishant.anomaly.model.Anomaly;
import com.nishant.anomaly.model.Event;
import com.nishant.anomaly.repository.AnomalyRepository;
import com.nishant.anomaly.repository.EventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class AnomalyIndexService {

    private final EventRepository eventRepository;
    private final AnomalyRepository anomalyRepository;

    public void indexEvent(Event event) {
        eventRepository.save(event);
        log.debug("Indexed event: id={}, service={}", event.getEventId(), event.getServiceId());
    }

    public void indexAnomaly(Anomaly anomaly) {
        anomalyRepository.save(anomaly);
        log.info("Indexed anomaly: id={}, type={}, service={}",
                anomaly.getAnomalyId(), anomaly.getType(), anomaly.getServiceId());
    }
}
