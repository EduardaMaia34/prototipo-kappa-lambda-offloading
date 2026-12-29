package ufersa.ic.speed;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ufersa.ic.common.EventCodec;
import ufersa.ic.common.TelemetryEvent;

public final class SpeedWorker {

    private static final Logger log = LoggerFactory.getLogger(SpeedWorker.class);

    private static final String TOPIC = env("KAFKA_TOPIC", "iot.telemetry.raw");
    private static final String BOOTSTRAP = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    private static final String GROUP_ID = env("KAFKA_GROUP_ID", "lambda-speed-group");
    private static final String RUN_ID = env("BENCHMARK_RUN_ID", "baseline");

    private static final String JDBC_URL = env("PG_URL", "jdbc:postgresql://localhost:5432/offloading_proto");
    private static final String PG_USER = env("PG_USER", "proto");
    private static final String PG_PASSWORD = env("PG_PASSWORD", "proto");

    private static final int WINDOW_SIZE = Integer.parseInt(env("SPEED_WINDOW_SIZE", "20"));

    // limiares medicos (nao esta correto, eh so para usar como exemplo)
    private static final double TEMP_HIGH_C = Double.parseDouble(env("VITALS_TEMP_HIGH_C", "38.0"));
    private static final double TEMP_LOW_C = Double.parseDouble(env("VITALS_TEMP_LOW_C", "35.0"));
    private static final double SPO2_MIN_PCT = Double.parseDouble(env("VITALS_SPO2_MIN_PCT", "92.0"));
    private static final int HR_MIN_BPM = Integer.parseInt(env("VITALS_HR_MIN_BPM", "50"));
    private static final int HR_MAX_BPM = Integer.parseInt(env("VITALS_HR_MAX_BPM", "120"));
    private static final int SYS_HIGH_MMHG = Integer.parseInt(env("VITALS_SYS_HIGH_MMHG", "180"));
    private static final int SYS_LOW_MMHG = Integer.parseInt(env("VITALS_SYS_LOW_MMHG", "90"));
    private static final int DIA_HIGH_MMHG = Integer.parseInt(env("VITALS_DIA_HIGH_MMHG", "120"));
    private static final int RR_MIN_RPM = Integer.parseInt(env("VITALS_RR_MIN_RPM", "8"));
    private static final int RR_MAX_RPM = Integer.parseInt(env("VITALS_RR_MAX_RPM", "28"));

    // V3: chave primaria composta (run_id, event_id) para isolar replays e benchmarks por rodada
    private static final String UPSERT_SQL = """
        INSERT INTO lambda_speed_metrics (
            event_id,
            device_id,
            task_id,
            execution_location,
            ingest_ts,
            processed_ts,
            payload_bytes,
            rolling_avg,
            is_anomaly,
            run_id,
            patient_id,
            spo2_pct,
            temp_c,
            hr_bpm,
            alert_reasons
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (run_id, event_id) DO UPDATE SET
            device_id = EXCLUDED.device_id,
            task_id = EXCLUDED.task_id,
            execution_location = EXCLUDED.execution_location,
            ingest_ts = EXCLUDED.ingest_ts,
            processed_ts = EXCLUDED.processed_ts,
            payload_bytes = EXCLUDED.payload_bytes,
            rolling_avg = EXCLUDED.rolling_avg,
            is_anomaly = EXCLUDED.is_anomaly,
            patient_id = EXCLUDED.patient_id,
            spo2_pct = EXCLUDED.spo2_pct,
            temp_c = EXCLUDED.temp_c,
            hr_bpm = EXCLUDED.hr_bpm,
            alert_reasons = EXCLUDED.alert_reasons
        """;

    private SpeedWorker() {}

    public static void main(String[] args) {
        AtomicBoolean running = new AtomicBoolean(true);
        Map<String, PatientWindowState> statesByPatient = new HashMap<>();

        Properties props = kafkaProps();

        try (
                Connection conn = openConnection();
                PreparedStatement upsert = conn.prepareStatement(UPSERT_SQL);
                KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)
        ) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Encerrando SpeedWorker...");
                running.set(false);
                consumer.wakeup();
            }));

            consumer.subscribe(List.of(TOPIC));
            log.info("SpeedWorker clínico ativo em runId={} topic={} group={}", RUN_ID, TOPIC, GROUP_ID);

            while (running.get()) {
                ConsumerRecords<String, String> records;
                try {
                    records = consumer.poll(Duration.ofMillis(500));
                } catch (WakeupException e) {
                    if (!running.get()) {
                        break;
                    }
                    throw e;
                }

                if (records.isEmpty()) {
                    continue;
                }

                int processed = 0;
                for (ConsumerRecord<String, String> record : records) {
                    TelemetryEvent event;
                    try {
                        event = EventCodec.fromJson(record.value());
                    } catch (IllegalArgumentException ex) {
                        log.warn("Evento inválido ignorado offset={} partition={}: {}",
                                record.offset(), record.partition(), ex.getMessage());
                        continue;
                    }

                    String patientKey = resolvePatientKey(event);
                    String stateKey = RUN_ID + ":" + patientKey;
                    PatientWindowState state = statesByPatient.computeIfAbsent(
                            stateKey, k -> new PatientWindowState(WINDOW_SIZE)
                    );

                    EvaluationResult eval = evaluateVitals(event, state, record);
                    double rollingMetric = eval.primaryRollingAvg();

                    bindUpsert(upsert, event, Instant.now(), rollingMetric, eval);
                    upsert.addBatch();
                    processed++;

                    if (eval.isAnomaly()) {
                        log.warn("Alerta clínico runId={} patient={} event={} reasons={}",
                                RUN_ID, patientKey, event.eventId(), eval.reasons());
                    }
                }

                if (processed > 0) {
                    upsert.executeBatch();
                    conn.commit();
                    consumer.commitSync();
                    log.debug("Lote persistido e comitado: {} eventos", processed);
                }
            }
        } catch (Exception e) {
            log.error("Falha fatal no SpeedWorker", e);
            System.exit(1);
        }
    }

    private static EvaluationResult evaluateVitals(
            TelemetryEvent event,
            PatientWindowState state,
            ConsumerRecord<String, String> record
    ) {
        TelemetryEvent.VitalSigns vitals = event.sinaisVitais();
        List<String> reasons = new ArrayList<>();
        Double primaryAvg = null;
        Double spo2Val = null;
        Double tempVal = null;
        Integer hrVal = null;

        if (vitals == null) {
            reasons.add("sinais_vitais_ausentes");
            log.warn("sinais_vitais ausente no evento {} (offset={})", event.eventId(), record.offset());
            return new EvaluationResult(false, 0.0, reasons, null, null, null);
        }

        if (vitals.spo2Pct() != null) {
            spo2Val = vitals.spo2Pct();
            primaryAvg = state.spo2.addAndAvg(spo2Val);
            if (spo2Val < SPO2_MIN_PCT) {
                reasons.add("spo2_baixo(" + spo2Val + ")");
            }
        }

        if (vitals.temperaturaC() != null) {
            tempVal = vitals.temperaturaC();
            double tempAvg = state.temp.addAndAvg(tempVal);
            if (primaryAvg == null) {
                primaryAvg = tempAvg;
            }
            if (tempVal >= TEMP_HIGH_C) {
                reasons.add("temperatura_alta(" + tempVal + ")");
            } else if (tempVal <= TEMP_LOW_C) {
                reasons.add("temperatura_baixa(" + tempVal + ")");
            }
        }

        if (vitals.frequenciaCardiacaBpm() != null) {
            hrVal = vitals.frequenciaCardiacaBpm();
            state.hr.addAndAvg(hrVal);
            if (hrVal > HR_MAX_BPM) {
                reasons.add("taquicardia(" + hrVal + ")");
            } else if (hrVal < HR_MIN_BPM) {
                reasons.add("bradicardia(" + hrVal + ")");
            }
        }

        if (vitals.pressaoSistolicaMmhg() != null) {
            int sys = vitals.pressaoSistolicaMmhg();
            state.systolic.addAndAvg(sys);
            if (sys >= SYS_HIGH_MMHG) {
                reasons.add("pa_sistolica_alta(" + sys + ")");
            } else if (sys <= SYS_LOW_MMHG) {
                reasons.add("pa_sistolica_baixa(" + sys + ")");
            }
        }

        if (vitals.pressaoDiastolicaMmhg() != null) {
            int dia = vitals.pressaoDiastolicaMmhg();
            state.diastolic.addAndAvg(dia);
            if (dia >= DIA_HIGH_MMHG) {
                reasons.add("pa_diastolica_alta(" + dia + ")");
            }
        }

        if (vitals.frequenciaRespiratoriaRpm() != null) {
            int rr = vitals.frequenciaRespiratoriaRpm();
            state.respRate.addAndAvg(rr);
            if (rr > RR_MAX_RPM || rr < RR_MIN_RPM) {
                reasons.add("fr_fora_faixa(" + rr + ")");
            }
        }

        boolean isAnomaly = !reasons.isEmpty();
        return new EvaluationResult(
                isAnomaly,
                primaryAvg != null ? primaryAvg : 0.0,
                reasons,
                spo2Val,
                tempVal,
                hrVal
        );
    }

    private static String resolvePatientKey(TelemetryEvent event) {
        if (event.patientId() != null && !event.patientId().isBlank()) {
            return event.patientId();
        }
        return event.deviceId() != null && !event.deviceId().isBlank() ? event.deviceId() : "unknown-patient";
    }

    private static Properties kafkaProps() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return props;
    }

    private static Connection openConnection() throws SQLException {
        Connection conn = DriverManager.getConnection(JDBC_URL, PG_USER, PG_PASSWORD);
        conn.setAutoCommit(false);
        return conn;
    }

    private static void bindUpsert(
            PreparedStatement ps,
            TelemetryEvent event,
            Instant processedTs,
            double rollingAvg,
            EvaluationResult eval
    ) throws SQLException {
        Instant ingestTs = event.ingestTs() != null ? event.ingestTs() : processedTs;
        String location = event.executionLocation() != null ? event.executionLocation().name() : "LOCAL";
        String patientId = resolvePatientKey(event);
        String taskId = event.taskId() != null && !event.taskId().isBlank() ? event.taskId() : "unknown-task";
        String alertReasons = eval.reasons().isEmpty() ? null : String.join(",", eval.reasons());

        ps.setString(1, event.eventId());
        ps.setString(2, event.deviceId());
        ps.setString(3, taskId);
        ps.setString(4, location);
        ps.setTimestamp(5, Timestamp.from(ingestTs));
        ps.setTimestamp(6, Timestamp.from(processedTs));
        ps.setInt(7, event.payloadBytes());
        ps.setDouble(8, rollingAvg);
        ps.setBoolean(9, eval.isAnomaly());
        ps.setString(10, RUN_ID);
        ps.setString(11, patientId);

        if (eval.spo2Pct() != null) ps.setDouble(12, eval.spo2Pct()); else ps.setNull(12, Types.DOUBLE);
        if (eval.tempC() != null) ps.setDouble(13, eval.tempC()); else ps.setNull(13, Types.DOUBLE);
        if (eval.hrBpm() != null) ps.setInt(14, eval.hrBpm()); else ps.setNull(14, Types.INTEGER);
        if (alertReasons != null) ps.setString(15, alertReasons); else ps.setNull(15, Types.VARCHAR);
    }

    private static String env(String key, String fallback) {
        String val = System.getenv(key);
        return (val == null || val.isBlank()) ? fallback : val;
    }

    private record EvaluationResult(
            boolean isAnomaly,
            double primaryRollingAvg,
            List<String> reasons,
            Double spo2Pct,
            Double tempC,
            Integer hrBpm
    ) {}

    private static final class RollingWindow {
        private final int maxSize;
        private final Deque<Double> values = new ArrayDeque<>();
        private double sum = 0.0;

        RollingWindow(int maxSize) {
            this.maxSize = maxSize;
        }

        double addAndAvg(double value) {
            values.addLast(value);
            sum += value;
            if (values.size() > maxSize) {
                sum -= values.removeFirst();
            }
            return sum / values.size();
        }
    }

    private static final class PatientWindowState {
        final RollingWindow spo2;
        final RollingWindow temp;
        final RollingWindow hr;
        final RollingWindow systolic;
        final RollingWindow diastolic;
        final RollingWindow respRate;

        PatientWindowState(int windowSize) {
            this.spo2 = new RollingWindow(windowSize);
            this.temp = new RollingWindow(windowSize);
            this.hr = new RollingWindow(windowSize);
            this.systolic = new RollingWindow(windowSize);
            this.diastolic = new RollingWindow(windowSize);
            this.respRate = new RollingWindow(windowSize);
        }
    }
}
