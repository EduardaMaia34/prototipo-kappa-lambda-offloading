package ufersa.ic.batch;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ufersa.ic.common.EventCodec;
import ufersa.ic.common.TelemetryEvent;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

public class BatchWorker {

    private static final Logger log = LoggerFactory.getLogger(BatchWorker.class);

    private static final String UPSERT_SQL = """
            INSERT INTO lambda_batch_aggregates (
                run_id, patient_id, device_id, execution_location,
                window_start, window_end,
                event_count, total_payload_bytes, avg_sensor_value,
                raw_event_count, unique_event_count, anomaly_count,
                avg_spo2_pct, max_temp_c, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())
            ON CONFLICT (run_id, patient_id, device_id, execution_location, window_start, window_end)
            DO UPDATE SET
                event_count         = EXCLUDED.event_count,
                total_payload_bytes = EXCLUDED.total_payload_bytes,
                avg_sensor_value    = EXCLUDED.avg_sensor_value,
                raw_event_count     = EXCLUDED.raw_event_count,
                unique_event_count  = EXCLUDED.unique_event_count,
                anomaly_count       = EXCLUDED.anomaly_count,
                avg_spo2_pct        = EXCLUDED.avg_spo2_pct,
                max_temp_c          = EXCLUDED.max_temp_c,
                updated_at          = NOW()
            """;

    public static void main(String[] args) throws Exception {
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = env("BATCH_TOPIC", "iot.telemetry.raw");
        String groupId = env("BATCH_GROUP_ID", "lambda-batch-group");
        String runId = env("BENCHMARK_RUN_ID", "baseline");
        int windowMinutes = Integer.parseInt(env("BATCH_WINDOW_MINUTES", "60"));
        int maxEmptyPolls = Integer.parseInt(env("BATCH_MAX_EMPTY_POLLS", "3"));

        double spo2Min = Double.parseDouble(env("VITALS_SPO2_MIN_PCT", "92.0"));
        double tempHigh = Double.parseDouble(env("VITALS_TEMP_HIGH_C", "38.0"));
        int hrHigh = Integer.parseInt(env("VITALS_HR_HIGH_BPM", "120"));

        String pgUrl = env("PG_URL", "jdbc:postgresql://localhost:5432/offloading_proto");
        String pgUser = env("PG_USER", "proto");
        String pgPass = env("PG_PASSWORD", "proto");

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");

        AtomicBoolean running = new AtomicBoolean(true);
        Map<WindowKey, WindowStats> windows = new HashMap<>();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
             Connection conn = DriverManager.getConnection(pgUrl, pgUser, pgPass)) {

            conn.setAutoCommit(false);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                running.set(false);
                consumer.wakeup();
            }));

            consumer.subscribe(List.of(topic));
            log.info("BatchWorker iniciado runId={} topic={} group={} windowMinutes={}",
                    runId, topic, groupId, windowMinutes);

            int emptyPolls = 0;
            int totalRead = 0;

            try {
                while (running.get() && emptyPolls < maxEmptyPolls) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
                    if (records.isEmpty()) {
                        emptyPolls++;
                        continue;
                    }
                    emptyPolls = 0;

                    for (ConsumerRecord<String, String> rec : records) {
                        totalRead++;
                        TelemetryEvent event;
                        try {
                            event = EventCodec.fromJson(rec.value());
                        } catch (Exception ex) {
                            log.warn("Poison pill ignorada offset={} erro={}", rec.offset(), ex.getMessage());
                            continue;
                        }

                        Instant ingest = event.ingestTs() != null ? event.ingestTs() : Instant.now();
                        Instant windowStart = floorToWindow(ingest, windowMinutes);
                        Instant windowEnd = windowStart.plus(Duration.ofMinutes(windowMinutes));

                        String patientId = nonBlank(event.patientId(), "unknown-patient");
                        String deviceId = nonBlank(event.deviceId(), "unknown-device");
                        String execLoc = event.executionLocation() != null ? event.executionLocation().name() : "UNKNOWN";


                        WindowKey key = new WindowKey(runId, patientId, deviceId, execLoc, windowStart, windowEnd);
                        WindowStats stats = windows.computeIfAbsent(key, k -> new WindowStats());

                        boolean isAnomaly = isClinicalAnomaly(event, spo2Min, tempHigh, hrHigh);
                        stats.add(event, isAnomaly);
                    }
                }
            } catch (WakeupException ignored) {
                log.info("Wakeup recebido, consolidando lote parcial...");
            }

            persistWindows(conn, windows);
            consumer.commitSync();
            log.info("BatchWorker concluído: runId={} lidos={} janelas={}", runId, totalRead, windows.size());
        }
    }

    private static void persistWindows(Connection conn, Map<WindowKey, WindowStats> windows) throws SQLException {
        if (windows.isEmpty()) {
            conn.commit();
            return;
        }
        try (PreparedStatement ps = conn.prepareStatement(UPSERT_SQL)) {
            for (var entry : windows.entrySet()) {
                WindowKey k = entry.getKey();
                WindowStats s = entry.getValue();

                Double avgSpo2 = s.spo2Count > 0 ? (s.spo2Sum / s.spo2Count) : null;
                Double maxTemp = s.hasTemp ? s.maxTemp : null;
                double avgSensor = avgSpo2 != null ? avgSpo2 : (maxTemp != null ? maxTemp : 0.0);

                ps.setString(1, k.runId());
                ps.setString(2, k.patientId());
                ps.setString(3, k.deviceId());
                ps.setString(4, k.executionLocation());
                ps.setTimestamp(5, Timestamp.from(k.windowStart()));
                ps.setTimestamp(6, Timestamp.from(k.windowEnd()));

                ps.setLong(7, s.rawEventCount);
                ps.setLong(8, s.totalPayloadBytes);
                ps.setDouble(9, avgSensor);

                ps.setLong(10, s.rawEventCount);
                ps.setLong(11, s.seenEventIds.size());
                ps.setLong(12, s.anomalyCount);

                if (avgSpo2 != null) ps.setDouble(13, avgSpo2);
                else ps.setNull(13, Types.DOUBLE);

                if (maxTemp != null) ps.setDouble(14, maxTemp);
                else ps.setNull(14, Types.DOUBLE);

                ps.addBatch();
            }
            ps.executeBatch();
            conn.commit();
        } catch (SQLException ex) {
            conn.rollback();
            throw ex;
        }
    }

    private static Instant floorToWindow(Instant ts, int windowMinutes) {
        long epochSeconds = ts.getEpochSecond();
        long windowSeconds = windowMinutes * 60L;
        long floored = Math.floorDiv(epochSeconds, windowSeconds) * windowSeconds;
        return Instant.ofEpochSecond(floored).truncatedTo(ChronoUnit.SECONDS);
    }

    private static boolean isClinicalAnomaly(TelemetryEvent event, double spo2Min, double tempHigh, int hrHigh) {
        var vitals = event.sinaisVitais();
        if (vitals == null) return false;
        boolean lowSpo2 = vitals.spo2Pct() != null && vitals.spo2Pct() < spo2Min;
        boolean highTemp = vitals.temperaturaC() != null && vitals.temperaturaC() >= tempHigh;
        boolean highHr = vitals.frequenciaCardiacaBpm() != null && vitals.frequenciaCardiacaBpm() > hrHigh;
        return lowSpo2 || highTemp || highHr;
    }

    private static String nonBlank(String val, String fallback) {
        return (val == null || val.isBlank()) ? fallback : val;
    }

    private static String env(String key, String fallback) {
        String val = System.getenv(key);
        return (val == null || val.isBlank()) ? fallback : val;
    }

    private record WindowKey(
            String runId,
            String patientId,
            String deviceId,
            String executionLocation,
            Instant windowStart,
            Instant windowEnd
    ) {}

    private static final class WindowStats {
        long rawEventCount = 0;
        long totalPayloadBytes = 0;
        long anomalyCount = 0;
        final Set<String> seenEventIds = new HashSet<>();
        double spo2Sum = 0.0;
        int spo2Count = 0;
        boolean hasTemp = false;
        double maxTemp = Double.NEGATIVE_INFINITY;

        void add(TelemetryEvent event, boolean isAnomaly) {
            rawEventCount++;
            if (event.payloadBytes() > 0) {
                totalPayloadBytes += event.payloadBytes();
            }
            if (event.eventId() != null && !event.eventId().isBlank()) {
                seenEventIds.add(event.eventId());
            }
            if (isAnomaly) {
                anomalyCount++;
            }

            var vitals = event.sinaisVitais();
            if (vitals != null) {
                if (vitals.spo2Pct() != null) {
                    spo2Sum += vitals.spo2Pct();
                    spo2Count++;
                }
                if (vitals.temperaturaC() != null) {
                    hasTemp = true;
                    maxTemp = Math.max(maxTemp, vitals.temperaturaC());
                }
            }
        }
    }
}
