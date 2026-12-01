package com.iot.platform.processor;

import com.iot.platform.model.AlertRecord;
import com.iot.platform.model.RawReading;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;

public class DeadSensorAndHealthProcessor implements Processor<String, RawReading, String, AlertRecord> {
    private static final Logger log = LoggerFactory.getLogger(DeadSensorAndHealthProcessor.class);

    private final String lastSeenStoreName;
    private final String sensorHealthStoreName;
    private final long deadTimeoutMs;
    private final long errorThreshold;

    private ProcessorContext<String, AlertRecord> context;
    private KeyValueStore<String, Long> lastSeenStore;
    private KeyValueStore<String, Long> sensorHealthStore;

    public DeadSensorAndHealthProcessor(String lastSeenStoreName, String sensorHealthStoreName) {
        this(lastSeenStoreName, sensorHealthStoreName, 60_000L, 20L); // 1 real minute dead timeout, 20 error threshold
    }

    public DeadSensorAndHealthProcessor(String lastSeenStoreName, String sensorHealthStoreName, long deadTimeoutMs, long errorThreshold) {
        this.lastSeenStoreName = lastSeenStoreName;
        this.sensorHealthStoreName = sensorHealthStoreName;
        this.deadTimeoutMs = deadTimeoutMs;
        this.errorThreshold = errorThreshold;
    }

    @Override
    public void init(ProcessorContext<String, AlertRecord> context) {
        this.context = context;
        this.lastSeenStore = context.getStateStore(lastSeenStoreName);
        this.sensorHealthStore = context.getStateStore(sensorHealthStoreName);

        // Schedule periodic punctuate every 10 seconds for dead sensor & health detection
        this.context.schedule(Duration.ofSeconds(10), PunctuationType.WALL_CLOCK_TIME, this::punctuate);
    }

    @Override
    public void process(Record<String, RawReading> record) {
        if (record.value() == null || record.value().getValue() == null) return;

        RawReading raw = record.value();
        String roomKey = raw.getRoomKey();
        double val = raw.getValue();
        long now = System.currentTimeMillis();

        // 1. Update last seen timestamp
        lastSeenStore.put(roomKey, now);

        // 2. Health check error counting (P2)
        if (Math.abs(val - 100.0) < 0.001) {
            Long errors = sensorHealthStore.get(roomKey);
            long count = (errors != null) ? errors + 1 : 1;
            sensorHealthStore.put(roomKey, count);
        } else {
            // 3. Out of safe range check (P7)
            if (val < 12.0 || val > 30.0) {
                String msg = String.format("Temperature %.1f°C is out of safe range [12.0, 30.0]°C", val);
                AlertRecord alert = new AlertRecord(raw.getUser(), raw.getRoom(), "out_of_safe_range", msg, raw.getTimestamp());
                log.warn("[P7 ALERT - SAFE RANGE] {}", alert);
                context.forward(record.withKey(roomKey).withValue(alert));
            }
        }
    }

    private void punctuate(long timestamp) {
        long now = System.currentTimeMillis();

        // Check for dead sensors
        try (KeyValueIterator<String, Long> iter = lastSeenStore.all()) {
            while (iter.hasNext()) {
                KeyValue<String, Long> entry = iter.next();
                String roomKey = entry.key;
                long lastSeen = entry.value;

                if (now - lastSeen > deadTimeoutMs) {
                    String[] parts = roomKey.split("/");
                    String user = parts.length > 0 ? parts[0] : "unknown";
                    String room = parts.length > 1 ? parts[1] : "unknown";

                    String msg = String.format("Sensor for room '%s' stopped sending data for > %.0f seconds",
                            room, deadTimeoutMs / 1000.0);
                    AlertRecord alert = new AlertRecord(user, room, "dead_sensor", msg, Instant.now().toString());
                    log.error("[P7 ALERT - DEAD SENSOR] {}", alert);
                    context.forward(new Record<>(roomKey, alert, now));

                    // Avoid spamming every 10 seconds by bumping lastSeen to now until next cycle
                    lastSeenStore.put(roomKey, now);
                }
            }
        }

        // Check sensor health thresholds
        try (KeyValueIterator<String, Long> iter = sensorHealthStore.all()) {
            while (iter.hasNext()) {
                KeyValue<String, Long> entry = iter.next();
                String roomKey = entry.key;
                long errors = entry.value;

                if (errors >= errorThreshold) {
                    String[] parts = roomKey.split("/");
                    String user = parts.length > 0 ? parts[0] : "unknown";
                    String room = parts.length > 1 ? parts[1] : "unknown";

                    String msg = String.format("Sensor '%s' needs maintenance: %d errors recorded", roomKey, errors);
                    AlertRecord alert = new AlertRecord(user, room, "needs_maintenance", msg, Instant.now().toString());
                    log.warn("[P2/P7 ALERT - NEEDS MAINTENANCE] {}", alert);
                    context.forward(new Record<>(roomKey, alert, now));

                    // Reset count after raising alert to start a new monitoring cycle
                    sensorHealthStore.put(roomKey, 0L);
                }
            }
        }
    }

    @Override
    public void close() {}
}
