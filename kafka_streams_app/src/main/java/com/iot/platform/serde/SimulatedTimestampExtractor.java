package com.iot.platform.serde;

import com.iot.platform.model.RawReading;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

public class SimulatedTimestampExtractor implements TimestampExtractor {
    private static final Logger log = LoggerFactory.getLogger(SimulatedTimestampExtractor.class);

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long previousTimestamp) {
        Object val = record.value();
        if (val instanceof RawReading) {
            String tsStr = ((RawReading) val).getTimestamp();
            if (tsStr != null && !tsStr.isEmpty()) {
                try {
                    return parseIsoToEpochMs(tsStr);
                } catch (Exception e) {
                    log.debug("Could not parse timestamp '{}': {}", tsStr, e.getMessage());
                }
            }
        }
        return record.timestamp() > 0 ? record.timestamp() : System.currentTimeMillis();
    }

    public static long parseIsoToEpochMs(String tsStr) {
        if (tsStr == null || tsStr.isEmpty()) return System.currentTimeMillis();
        try {
            if (tsStr.endsWith("Z")) {
                return Instant.parse(tsStr).toEpochMilli();
            }
            return LocalDateTime.parse(tsStr).toInstant(ZoneOffset.UTC).toEpochMilli();
        } catch (Exception e) {
            return System.currentTimeMillis();
        }
    }
}
