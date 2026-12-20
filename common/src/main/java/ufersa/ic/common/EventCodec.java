package ufersa.ic.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

public final class EventCodec {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private EventCodec() {}

    public static TelemetryEvent fromJson(String json) {
        try {
            return MAPPER.readValue(json, TelemetryEvent.class);
        } catch (Exception e) {
            throw new IllegalArgumentException("JSON de telemetria inválido", e);
        }
    }

    public static String toJson(TelemetryEvent event) {
        try {
            return MAPPER.writeValueAsString(event);
        } catch (Exception e) {
            throw new IllegalStateException("Falha ao serializar TelemetryEvent", e);
        }
    }
}
