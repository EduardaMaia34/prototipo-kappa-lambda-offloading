package ufersa.ic.common;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TelemetryEvent(
        @JsonProperty("schema_version") String schemaVersion,
        @JsonProperty("event_id") String eventId,
        @JsonProperty("device_id") String deviceId,
        @JsonProperty("gateway_id") String gatewayId,
        @JsonProperty("task_id") String taskId,
        @JsonProperty("protocol") String protocol,
        @JsonProperty("ingest_ts") Instant ingestTs,
        @JsonProperty("execution_location") ExecutionLocation executionLocation,
        @JsonProperty("offload_policy") String offloadPolicy,
        @JsonProperty("rule_version") String ruleVersion,
        @JsonProperty("payload_bytes") int payloadBytes,
        @JsonProperty("sensores") SensorReadings sensores,
        @JsonProperty("telemetria_execucao") ExecutionTelemetry telemetriaExecucao
) {
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record SensorReadings(
            @JsonProperty("temperatura_c") Double temperaturaC,
            @JsonProperty("umidade_pct") Double umidadePct,
            @JsonProperty("pressao_hpa") Double pressaoHpa
    ) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record ExecutionTelemetry(
            @JsonProperty("latencia_ms") Double latenciaMs,
            @JsonProperty("cpu_pct") Double cpuPct,
            @JsonProperty("bateria_pct") Double bateriaPct
    ) {}
}
