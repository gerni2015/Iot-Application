package com.iot.platform.topology;

import com.iot.platform.model.*;
import com.iot.platform.processor.ActuationProcessor;
import com.iot.platform.processor.DeadSensorAndHealthProcessor;
import com.iot.platform.processor.EnergyBillProcessor;
import com.iot.platform.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

public class IoTTopologyBuilder {
    private static final Logger log = LoggerFactory.getLogger(IoTTopologyBuilder.class);

    // Topic Constants
    public static final String RAW_READINGS_TOPIC = "raw-readings";
    public static final String USER_SETTINGS_TOPIC = "user-settings";
    public static final String CLEAN_READINGS_TOPIC = "clean-readings";
    public static final String HEATPUMP_COMMANDS_TOPIC = "heatpump-commands";
    public static final String HOME_STATS_TOPIC = "home-stats";
    public static final String ENERGY_BILL_TOPIC = "energy-bill";
    public static final String ALERTS_TOPIC = "alerts";
    public static final String LEADERBOARD_TOPIC = "leaderboard";

    // State Store Constants
    public static final String USER_SETTINGS_STORE = "user-settings-store";
    public static final String HEATPUMP_STATE_STORE = "heatpump-state-store";
    public static final String SENSOR_HEALTH_STORE = "sensor-health-store";
    public static final String SENSOR_LAST_SEEN_STORE = "sensor-last-seen-store";
    public static final String DAILY_ENERGY_STORE = "daily-energy-store";

    public static Topology buildTopology() {
        StreamsBuilder builder = new StreamsBuilder();

        // -------------------------------------------------------------
        // 0. Register State Stores for Processors
        // -------------------------------------------------------------
        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(HEATPUMP_STATE_STORE),
                        Serdes.String(),
                        Serdes.Integer()
                )
        );

        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(SENSOR_HEALTH_STORE),
                        Serdes.String(),
                        Serdes.Long()
                )
        );

        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(SENSOR_LAST_SEEN_STORE),
                        Serdes.String(),
                        Serdes.Long()
                )
        );

        builder.addStateStore(
                Stores.keyValueStoreBuilder(
                        Stores.persistentKeyValueStore(DAILY_ENERGY_STORE),
                        Serdes.String(),
                        JsonSerde.of(UserDailyStats.class)
                )
        );

        // -------------------------------------------------------------
        // P3. Comfort Settings (KTable)
        // -------------------------------------------------------------
        KTable<String, UserSettings> userSettingsTable = builder.table(
                USER_SETTINGS_TOPIC,
                Consumed.with(Serdes.String(), JsonSerde.of(UserSettings.class)),
                Materialized.<String, UserSettings, KeyValueStore<Bytes, byte[]>>as(USER_SETTINGS_STORE)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(JsonSerde.of(UserSettings.class))
        );

        // -------------------------------------------------------------
        // P2. Raw Stream & Clean Readings Filter
        // -------------------------------------------------------------
        KStream<String, RawReading> rawStream = builder.stream(
                RAW_READINGS_TOPIC,
                Consumed.with(Serdes.String(), JsonSerde.of(RawReading.class))
        );

        // Filter valid readings (discard malformed or nulls, remove values == 100.0)
        KStream<String, CleanReading> cleanStream = rawStream
                .filter((key, raw) -> raw != null && raw.getValue() != null && Math.abs(raw.getValue() - 100.0) >= 0.001)
                .mapValues(CleanReading::fromRaw);

        // Sink clean readings to clean-readings topic
        cleanStream.to(
                CLEAN_READINGS_TOPIC,
                Produced.with(Serdes.String(), JsonSerde.of(CleanReading.class))
        );

        // -------------------------------------------------------------
        // P2 & P7. Alerts: Dead Sensor, Safe Range & Sensor Health
        // -------------------------------------------------------------
        KStream<String, AlertRecord> alertsStream = rawStream.process(
                () -> new DeadSensorAndHealthProcessor(SENSOR_LAST_SEEN_STORE, SENSOR_HEALTH_STORE),
                SENSOR_LAST_SEEN_STORE,
                SENSOR_HEALTH_STORE
        );

        alertsStream.to(
                ALERTS_TOPIC,
                Produced.with(Serdes.String(), JsonSerde.of(AlertRecord.class))
        );

        // -------------------------------------------------------------
        // P4. Actuate: Join Clean Readings with User Settings KTable
        // -------------------------------------------------------------
        // Clean readings are keyed by <user>/<room>. Re-key by user to join with KTable
        KStream<String, CleanReading> cleanByUser = cleanStream
                .selectKey((key, reading) -> reading.getUser());

        KStream<String, EnrichedReading> enrichedByUser = cleanByUser.join(
                userSettingsTable,
                (reading, settings) -> new EnrichedReading(reading, settings),
                Joined.with(Serdes.String(), JsonSerde.of(CleanReading.class), JsonSerde.of(UserSettings.class))
        );

        // Re-key back to roomKey (<user>/<room>) for room-level heat pump actuation
        KStream<String, EnrichedReading> enrichedByRoom = enrichedByUser
                .selectKey((user, enriched) -> enriched.getReading().getRoomKey());

        // Process actuation decisions with state store tracking
        KStream<String, HeatpumpCommand> commandStream = enrichedByRoom.process(
                () -> new ActuationProcessor(HEATPUMP_STATE_STORE),
                HEATPUMP_STATE_STORE
        );

        commandStream.to(
                HEATPUMP_COMMANDS_TOPIC,
                Produced.with(Serdes.String(), JsonSerde.of(HeatpumpCommand.class))
        );

        // -------------------------------------------------------------
        // P5. Home Statistics: Mean, Min, Max over 1-minute window
        // -------------------------------------------------------------
        KStream<String, HomeStats> homeStatsStream = cleanByUser
                .groupByKey(Grouped.with(Serdes.String(), JsonSerde.of(CleanReading.class)))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
                .aggregate(
                        HomeStats::new,
                        (user, reading, stats) -> stats.add(reading),
                        Materialized.<String, HomeStats, WindowStore<Bytes, byte[]>>as("home-stats-window-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerde.of(HomeStats.class))
                )
                .toStream()
                .map((windowedKey, stats) -> {
                    stats.setWindowStart(Instant.ofEpochMilli(windowedKey.window().start()).toString());
                    stats.setWindowEnd(Instant.ofEpochMilli(windowedKey.window().end()).toString());
                    return KeyValue.pair(windowedKey.key(), stats);
                });

        homeStatsStream.to(
                HOME_STATS_TOPIC,
                Produced.with(Serdes.String(), JsonSerde.of(HomeStats.class))
        );

        // -------------------------------------------------------------
        // P6. Energy Bill
        // -------------------------------------------------------------
        KStream<String, EnergyBill> billStream = enrichedByRoom.process(
                () -> new EnergyBillProcessor(DAILY_ENERGY_STORE, HEATPUMP_STATE_STORE),
                DAILY_ENERGY_STORE,
                HEATPUMP_STATE_STORE
        );

        billStream.to(
                ENERGY_BILL_TOPIC,
                Produced.with(Serdes.String(), JsonSerde.of(EnergyBill.class))
        );

        // -------------------------------------------------------------
        // P8. Neighbourhood Leaderboard
        // -------------------------------------------------------------
        KStream<String, LeaderboardEntry> leaderboardStream = billStream
                .selectKey((user, bill) -> "GLOBAL_LEADERBOARD")
                .groupByKey(Grouped.with(Serdes.String(), JsonSerde.of(EnergyBill.class)))
                .aggregate(
                        LeaderboardRanking::new,
                        (key, bill, ranking) -> ranking.addBill(bill),
                        Materialized.<String, LeaderboardRanking, KeyValueStore<Bytes, byte[]>>as("leaderboard-ranking-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(JsonSerde.of(LeaderboardRanking.class))
                )
                .toStream()
                .flatMap((key, ranking) -> {
                    List<LeaderboardEntry> entries = ranking.computeEntries();
                    return entries.stream()
                            .map(entry -> KeyValue.pair(entry.getUser(), entry))
                            .toList();
                });

        leaderboardStream.to(
                LEADERBOARD_TOPIC,
                Produced.with(Serdes.String(), JsonSerde.of(LeaderboardEntry.class))
        );

        return builder.build();
    }
}
