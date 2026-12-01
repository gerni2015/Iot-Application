package com.iot.platform.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;

public class JsonSerde<T> implements Serde<T> {
    private static final Logger log = LoggerFactory.getLogger(JsonSerde.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper().registerModule(new JavaTimeModule());

    private final Class<T> targetClass;

    public JsonSerde(Class<T> targetClass) {
        this.targetClass = targetClass;
    }

    public static <T> JsonSerde<T> of(Class<T> targetClass) {
        return new JsonSerde<>(targetClass);
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {}

    @Override
    public void close() {}

    @Override
    public Serializer<T> serializer() {
        return (topic, data) -> {
            if (data == null) return null;
            try {
                return OBJECT_MAPPER.writeValueAsBytes(data);
            } catch (Exception e) {
                log.error("Error serializing JSON for topic {}: {}", topic, e.getMessage());
                return null;
            }
        };
    }

    @Override
    public Deserializer<T> deserializer() {
        return (topic, data) -> {
            if (data == null || data.length == 0) return null;
            try {
                return OBJECT_MAPPER.readValue(data, targetClass);
            } catch (IOException e) {
                log.warn("Malformed JSON received on topic {}: {}", topic, e.getMessage());
                return null;
            }
        };
    }
}
