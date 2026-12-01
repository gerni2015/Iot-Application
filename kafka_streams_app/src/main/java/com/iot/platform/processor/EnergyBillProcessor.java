package com.iot.platform.processor;

import com.iot.platform.model.CleanReading;
import com.iot.platform.model.EnergyBill;
import com.iot.platform.model.EnrichedReading;
import com.iot.platform.model.UserDailyStats;
import com.iot.platform.model.UserSettings;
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
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class EnergyBillProcessor implements Processor<String, EnrichedReading, String, EnergyBill> {
    private static final Logger log = LoggerFactory.getLogger(EnergyBillProcessor.class);

    private final String dailyEnergyStoreName;
    private final String heatpumpStateStoreName;
    private final long dayDurationMs;

    private ProcessorContext<String, EnergyBill> context;
    private KeyValueStore<String, UserDailyStats> dailyEnergyStore;
    private KeyValueStore<String, Integer> heatpumpStateStore;

    public EnergyBillProcessor(String dailyEnergyStoreName, String heatpumpStateStoreName) {
        this.dailyEnergyStoreName = dailyEnergyStoreName;
        this.heatpumpStateStoreName = heatpumpStateStoreName;

        // Default simulated day is 24 real minutes (1440 seconds). Can be adjusted via env var for testing.
        String envDay = System.getenv("SIMULATED_DAY_DURATION_SEC");
        if (envDay != null && !envDay.isEmpty()) {
            this.dayDurationMs = Long.parseLong(envDay) * 1000L;
            log.info("Configured SIMULATED_DAY_DURATION_SEC = {} s", envDay);
        } else {
            this.dayDurationMs = 24 * 60 * 1000L; // 24 real minutes = 1440 simulated minutes
        }
    }

    @Override
    public void init(ProcessorContext<String, EnergyBill> context) {
        this.context = context;
        this.dailyEnergyStore = context.getStateStore(dailyEnergyStoreName);
        this.heatpumpStateStore = context.getStateStore(heatpumpStateStoreName);

        // Schedule punctuate at the end of each simulated day
        this.context.schedule(Duration.ofMillis(dayDurationMs), PunctuationType.WALL_CLOCK_TIME, this::punctuate);
    }

    @Override
    public void process(Record<String, EnrichedReading> record) {
        if (record.value() == null || record.value().getReading() == null) return;

        CleanReading reading = record.value().getReading();
        UserSettings settings = record.value().getSettings();
        if (settings == null) {
            settings = UserSettings.defaultFor(reading.getUser());
        }

        String user = reading.getUser();
        String roomKey = reading.getRoomKey();

        // Check if heat pump was ON
        Integer hpStatus = heatpumpStateStore.get(roomKey);
        boolean isHpOn = (hpStatus != null && hpStatus == 1);

        // Check comfort
        double temp = reading.getValue();
        boolean isComfortable = (temp >= settings.getEffectiveMin() && temp <= settings.getEffectiveMax());

        // Extract hour
        int hour = 12; // fallback midday
        if (reading.getTimestamp() != null) {
            try {
                String ts = reading.getTimestamp();
                if (ts.endsWith("Z")) ts = ts.substring(0, ts.length() - 1);
                hour = LocalDateTime.parse(ts).getHour();
            } catch (Exception ignored) {}
        }

        UserDailyStats stats = dailyEnergyStore.get(user);
        if (stats == null) {
            stats = new UserDailyStats(user);
        }

        stats.addReading(isHpOn, hour, isComfortable);
        dailyEnergyStore.put(user, stats);
    }

    private void punctuate(long timestamp) {
        log.info("[P6/P8 PUNCTUATE] Simulated day completed. Generating energy bills...");
        String today = DateTimeFormatter.ISO_INSTANT.format(Instant.now());

        try (KeyValueIterator<String, UserDailyStats> iter = dailyEnergyStore.all()) {
            while (iter.hasNext()) {
                KeyValue<String, UserDailyStats> entry = iter.next();
                UserDailyStats stats = entry.value;

                EnergyBill bill = new EnergyBill(
                        stats.getUser(),
                        stats.getActiveMinutes(),
                        stats.getEnergyKwh(),
                        stats.getCost(),
                        stats.getComfortPercent(),
                        today,
                        Instant.now().toString()
                );

                log.info("[P6 ENERGY BILL] User='{}', ActiveMinutes={}, Cost={:.4f}€, Comfort={:.1f}%",
                        bill.getUser(), bill.getActiveMinutes(), bill.getCost(), bill.getComfortPercent());

                context.forward(new Record<>(bill.getUser(), bill, timestamp));
            }
        }

        // Reset store for next simulated day
        try (KeyValueIterator<String, UserDailyStats> iter = dailyEnergyStore.all()) {
            while (iter.hasNext()) {
                dailyEnergyStore.delete(iter.next().key);
            }
        }
    }

    @Override
    public void close() {}
}
