package com.nishant.anomaly.controller;

import com.nishant.anomaly.model.Anomaly;
import com.nishant.anomaly.model.Event;
import com.nishant.anomaly.repository.AnomalyRepository;
import com.nishant.anomaly.repository.EventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class AnomalyController {

    private final AnomalyRepository anomalyRepository;
    private final EventRepository eventRepository;

    /** Get all anomalies for a service — sub-100ms via Elasticsearch */
    @GetMapping("/anomalies/{serviceId}")
    public ResponseEntity<List<Anomaly>> getAnomalies(@PathVariable String serviceId) {
        return ResponseEntity.ok(anomalyRepository.findByServiceId(serviceId));
    }

    /** Get anomalies by type */
    @GetMapping ("/anomalies/type/{type}")
    public ResponseEntity<List<Anomaly>> getByType(@PathVariable Anomaly.AnomalyType type) {
        return ResponseEntity.ok(anomalyRepository.findByType(type));
    }

    /** Search events by service + time range */
    @GetMapping("/events/{serviceId}")
    public ResponseEntity<List<Event>> getEvents(
            @PathVariable String serviceId,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to) {
        return ResponseEntity.ok(eventRepository.findByServiceIdAndTimestampBetween(serviceId, from, to));
    }
}
