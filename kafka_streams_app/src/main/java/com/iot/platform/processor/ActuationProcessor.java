package com.iot.platform.processor;

import com.iot.platform.model.CleanReading;
import com.iot.platform.model.EnrichedReading;
import com.iot.platform.model.HeatpumpCommand;
import com.iot.platform.model.UserSettings;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ActuationProcessor implements Processor<String, EnrichedReading, String, HeatpumpCommand> {
    private static final Logger log = LoggerFactory.getLogger(ActuationProcessor.class);

    private final String stateStoreName;
    private ProcessorContext<String, HeatpumpCommand> context;
    private KeyValueStore<String, Integer> heatpumpStateStore;

    // Optional delay for Phase 3 backpressure experiment
    private long sleepMs = 0;

    public ActuationProcessor(String stateStoreName) {
        this.stateStoreName = stateStoreName;
        String envSleep = System.getenv("SIMULATE_SLOW_ACTUATION_MS");
        if (envSleep != null && !envSleep.isEmpty()) {
            try {
                this.sleepMs = Long.parseLong(envSleep);
                log.info("Configured SIMULATE_SLOW_ACTUATION_MS = {} ms", sleepMs);
            } catch (NumberFormatException ignored) {}
        }
    }

    @Override
    public void init(ProcessorContext<String, HeatpumpCommand> context) {
        this.context = context;
        this.heatpumpStateStore = context.getStateStore(stateStoreName);
    }

    @Override
    public void process(Record<String, EnrichedReading> record) {
        if (record.value() == null || record.value().getReading() == null) {
            return;
        }

        CleanReading reading = record.value().getReading();
        UserSettings settings = record.value().getSettings();
        if (settings == null) {
            settings = UserSettings.defaultFor(reading.getUser());
        }

        String roomKey = reading.getRoomKey();
        double temp = reading.getValue();
        String mode = settings.getMode();

        Integer currentStatus = heatpumpStateStore.get(roomKey);
        int current = (currentStatus != null) ? currentStatus : 0;
        int target = current;

        // P4 Actuation rules
        if ("away".equalsIgnoreCase(mode)) {
            // Anti-freeze: heat pump off unless temp < 12
            target = (temp < 12.0) ? 1 : 0;
        } else if ("eco".equalsIgnoreCase(mode)) {
            // Eco: 17 - 20
            if (temp < 17.0) {
                target = 1;
            } else if (temp > 20.0) {
                target = 0;
            }
        } else {
            // Comfort: user defined (default 20 - 25)
            double minTemp = settings.getEffectiveMin();
            double maxTemp = settings.getEffectiveMax();
            if (temp < minTemp) {
                target = 1;
            } else if (temp > maxTemp) {
                target = 0;
            }
        }

        // Backpressure simulation hook (for 3rd level scaling tests)
        if (sleepMs > 0) {
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // State check: A command must only be sent when the heat pump changes state!
        if (currentStatus == null || current != target) {
            heatpumpStateStore.put(roomKey, target);
            String reason = String.format("Temp=%.1f°C, Mode=%s, Range=[%.1f, %.1f]",
                    temp, mode, settings.getEffectiveMin(), settings.getEffectiveMax());
            HeatpumpCommand cmd = new HeatpumpCommand(
                    reading.getUser(),
                    reading.getRoom(),
                    target,
                    reason,
                    reading.getTimestamp()
            );

            log.info("[P4 ACTUATION] Emitting command for {} -> status={} ({})", roomKey, target, reason);
            context.forward(record.withKey(roomKey).withValue(cmd));
        }
    }

    @Override
    public void close() {}
}
