package com.nishant.anomaly.repository;

import com.nishant.anomaly.model.Event;
import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;

@Repository
public interface EventRepository extends ElasticsearchRepository<Event, String> {
    List<Event> findByServiceIdAndTimestampBetween(String serviceId, Instant from, Instant to);
    List<Event> findByStatusCodeGreaterThanEqual(int statusCode);
}
