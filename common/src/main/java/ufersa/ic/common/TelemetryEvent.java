package ufersa.ic.common;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TelemetryEvent(
        @JsonProperty("schema_version") String schemaVersion,
        @JsonProperty("event_id") String eventId,
        @JsonProperty("patient_id") String patientId,
        @JsonProperty("device_id") String deviceId,
        @JsonProperty("gateway_id") String gatewayId,
        @JsonProperty("task_id") String taskId,
        @JsonProperty("protocol") String protocol,
        @JsonProperty("ingest_ts") Instant ingestTs,
        @JsonProperty("execution_location") ExecutionLocation executionLocation,
        @JsonProperty("offload_policy") String offloadPolicy,
        @JsonProperty("rule_version") String ruleVersion,
        @JsonProperty("payload_bytes") int payloadBytes,
        @JsonProperty("sinais_vitais") VitalSigns sinaisVitais,
        @JsonProperty("telemetria_execucao") ExecutionTelemetry telemetriaExecucao
) {
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record VitalSigns(
            @JsonProperty("temperatura_c") Double temperaturaC,
            @JsonProperty("spo2_pct") Double spo2Pct,
            @JsonProperty("frequencia_cardiaca_bpm") Integer frequenciaCardiacaBpm,
            @JsonProperty("pressao_sistolica_mmhg") Integer pressaoSistolicaMmhg,
            @JsonProperty("pressao_diastolica_mmhg") Integer pressaoDiastolicaMmhg,
            @JsonProperty("frequencia_respiratoria_rpm") Integer frequenciaRespiratoriaRpm
    ) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record ExecutionTelemetry(
            @JsonProperty("latencia_ms") Double latenciaMs,
            @JsonProperty("cpu_pct") Double cpuPct,
            @JsonProperty("bateria_pct") Double bateriaPct
    ) {}
}
