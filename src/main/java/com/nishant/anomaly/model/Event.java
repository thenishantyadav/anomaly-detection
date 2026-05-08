package com.nishant.anomaly.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.elasticsearch.annotations.DateFormat;
import org.springframework.data.elasticsearch.annotations.Document;
import org.springframework.data.elasticsearch.annotations.Field;
import org.springframework.data.elasticsearch.annotations.FieldType;

import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
@Document(indexName = "events")
public class Event {

    @Id
    private String eventId;

    @Field(type = FieldType.Keyword)
    private String serviceId;

    @Field(type = FieldType.Keyword)
    private String endpoint;

    @Field(type = FieldType.Long)
    private long latencyMs;

    @Field(type = FieldType.Integer)
    private int statusCode;

    @Field(type = FieldType.Double)
    private double errorRate;

    @Field(type = FieldType.Keyword)
    private String region;

    @Field(type = FieldType.Date, format = DateFormat.epoch_millis)
    private Instant timestamp;
}
