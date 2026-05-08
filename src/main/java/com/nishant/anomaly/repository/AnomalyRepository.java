package com.nishant.anomaly.repository;

import com.nishant.anomaly.model.Anomaly;
import org.springframework.data.elasticsearch.repository.ElasticsearchRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface AnomalyRepository extends ElasticsearchRepository<Anomaly, String> {
    List<Anomaly> findByServiceId(String serviceId);
    List<Anomaly> findByType(Anomaly.AnomalyType type);
}
