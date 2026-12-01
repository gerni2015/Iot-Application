package com.iot.platform;

import com.iot.platform.serde.SimulatedTimestampExtractor;
import com.iot.platform.topology.IoTTopologyBuilder;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyDescription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.time.Duration;
import java.util.Properties;

public class IoTStreamsApp {
    private static final Logger log = LoggerFactory.getLogger(IoTStreamsApp.class);

    public static void main(String[] args) {
        log.info("Starting IoT Cloud Kafka Streams Application...");

        String bootstrapServers = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
        if (bootstrapServers == null || bootstrapServers.isEmpty()) {
            bootstrapServers = "localhost:29092";
        }

        String appId = System.getenv("APPLICATION_ID");
        if (appId == null || appId.isEmpty()) {
            appId = "iot-cloud-streams-app";
        }

        int streamThreads = 1;
        String threadsEnv = System.getenv("NUM_STREAM_THREADS");
        if (threadsEnv != null && !threadsEnv.isEmpty()) {
            try {
                streamThreads = Integer.parseInt(threadsEnv);
            } catch (NumberFormatException ignored) {}
        }

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG, SimulatedTimestampExtractor.class.getName());
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, streamThreads);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);

        // Build single topology for all pipelines P2 to P8
        Topology topology = IoTTopologyBuilder.buildTopology();
        TopologyDescription description = topology.describe();

        System.out.println("================================================================================");
        System.out.println("              KAFKA STREAMS TOPOLOGY DESCRIPTION (Topology.describe())          ");
        System.out.println("================================================================================");
        System.out.println(description);
        System.out.println("================================================================================");

        // Save description to report file if accessible
        saveTopologyDescriptionToFile(description.toString());

        KafkaStreams streams = new KafkaStreams(topology, props);

        // State change listener
        streams.setStateListener((newState, oldState) -> {
            log.info("Kafka Streams State Changed from {} to {}", oldState, newState);
        });

        // Graceful shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Initiating graceful shutdown of Kafka Streams application...");
            streams.close(Duration.ofSeconds(10));
            log.info("Kafka Streams application stopped.");
        }));

        try {
            streams.start();
            log.info("Kafka Streams application started successfully with application.id='{}' and {} thread(s).",
                    appId, streamThreads);
        } catch (Exception e) {
            log.error("Fatal error starting Kafka Streams: {}", e.getMessage(), e);
            System.exit(1);
        }
    }

    private static void saveTopologyDescriptionToFile(String desc) {
        String[] possiblePaths = {
                "../report/topology_description.txt",
                "report/topology_description.txt",
                "topology_description.txt"
        };
        for (String path : possiblePaths) {
            File f = new File(path);
            File parent = f.getParentFile();
            if (parent != null && !parent.exists()) {
                parent.mkdirs();
            }
            try (FileWriter writer = new FileWriter(f)) {
                writer.write(desc);
                log.info("Saved Topology.describe() to file: {}", f.getAbsolutePath());
                break;
            } catch (IOException ignored) {}
        }
    }
}
