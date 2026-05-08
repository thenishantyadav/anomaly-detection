package com.nishant.anomaly.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.elasticsearch.annotations.Document;
import org.springframework.data.elasticsearch.annotations.Field;
import org.springframework.data.elasticsearch.annotations.FieldType;

import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Document(indexName = "anomalies")
public class Anomaly {

    @Id
    private String anomalyId;

    @Field(type = FieldType.Keyword)
    private String serviceId;

    @Field(type = FieldType.Keyword)
    private AnomalyType type;

    @Field(type = FieldType.Double)
    private double score;           // Z-score or error rate value

    @Field(type = FieldType.Double)
    private double threshold;

    @Field(type = FieldType.Text)
    private String description;

    @Field(type = FieldType.Keyword)
    private String sourceEventId;

    @Field(type = FieldType.Date)
    private Instant detectedAt;

    public enum AnomalyType {
        HIGH_LATENCY,
        HIGH_ERROR_RATE,
        STATISTICAL_OUTLIER
    }
}
