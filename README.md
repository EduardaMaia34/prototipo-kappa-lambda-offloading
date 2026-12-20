Protótipo Experimental de Offloading Computacional em Sistemas IoT (Lambda vs. Kappa)

Documentação cronológica do protótipo multimódulo em Java desenvolvido para a Iniciação Científica (PICI — UFERSA, Offloading Computacional em Sistemas IoT com Arquiteturas Lambda e Kappa), organizada na sequência em que a infraestrutura, o Maven, os tópicos, as tabelas e o contrato foram configurados e validados.

1. Concepção Arquitetural (Lambda vs. Kappa)

Definição do objetivo experimental e da separação entre os dois pipelines sobre o mesmo cenário de offloading (LOCAL, EDGE, CLOUD):

Origem e borda: dispositivos IoT (ESP32, Pico ou simulados) enviam leituras (temperatura, umidade, pressão) via MQTT/CoAP a um Gateway de Borda com pré-processamento leve e decisão inicial de offloading.

Arquitetura Lambda (dois ramos):

Tópico iot.telemetry.raw.

Speed Layer (lambda-speed): processamento em quase tempo real (janela deslizante/média móvel, anomalia e UPSERT idempotente).

Batch Layer (lambda-batch, a implementar): consolidação histórica em lote.

Serving Layer: consulta combinada em PostgreSQL.

Arquitetura Kappa (fluxo único + replay):

Tópico iot.telemetry.events (log imutável particionado).

Stream Processing (kappa, a implementar): processamento contínuo com reprocessamento via replay do log quando a regra muda.

2. Infraestrutura Docker Compose (Kafka 3.9.0 KRaft + PostgreSQL 16)

Estruturação do docker-compose.yml e subida dos serviços:

Kafka (kafka-proto): Apache Kafka 3.9.0 em modo KRaft (sem ZooKeeper), configurado com PLAINTEXT://localhost:9092 para clientes e 127.0.0.1:9093 para o controller.

PostgreSQL (postgres-proto): PostgreSQL 16 com banco offloading_proto, usuário/senha proto e volume persistente postgres_data.

Inicialização: docker compose up -d.

3. Estrutura Maven Multimódulo e POMs

Configuração da base multimódulo em Java 21 (prototipo, common e lambda-speed):

Padronização do groupId ufersa.ic no POM raiz (packaging: pom), no common/pom.xml e no <parent> do lambda-speed/pom.xml.

Centralização de versões em <dependencyManagement> no POM raiz (kafka-clients 3.9.0, jackson-databind e jackson-datatype-jsr310 2.18.2, postgresql 42.7.5, slf4j-simple 2.0.16).

Vínculo de lambda-speed ao módulo common.

prototipo/
├── pom.xml
├── docker-compose.yml
├── common/
│   ├── pom.xml
│   └── src/main/java/ufersa/ic/common/
└── lambda-speed/
    ├── pom.xml
    └── src/main/java/ufersa/ic/speed/

4. Criação e Padronização dos Tópicos no Kafka

Configuração dos tópicos iot.telemetry.raw e iot.telemetry.events com simetria de 3 partições e fator de replicação 1:

docker exec -it kafka-proto /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --alter --topic iot.telemetry.raw --partitions 3

docker exec -it kafka-proto /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe

5. Criação e Conferência das Tabelas no PostgreSQL

Validação das três tabelas no banco offloading_proto (schema public, owner proto) via \dt:

lambda_speed_metrics — chave primária event_id, metadados de offloading, ingest_ts, processed_ts, payload_bytes, rolling_avg e is_anomaly.

lambda_batch_aggregates — chave composta (device_id, execution_location, window_start), event_count, total_payload_bytes e avg_sensor_value.

kappa_state — chave primária event_id, device_id, task_id, execution_location, rule_version, ingest_ts, payload_bytes e is_anomaly.

6. Definição do Contrato JSON

Alinhamento do contrato de mensagem ao diagrama (event_id, device_id, task_id, ingest_ts, execution_location, payload_bytes, sensores) com rastreabilidade de borda (gateway_id, protocol, offload_policy), rule_version, schema_version e telemetria_execucao:

{
  "schema_version": "1.0",
  "event_id": "8f2c1b9e-5d7a-4b1e-9a3f-12c8e7a04d11",
  "device_id": "esp32-mossoro-01",
  "gateway_id": "gw-edge-01",
  "task_id": "fft-env-0019",
  "protocol": "MQTT",
  "ingest_ts": "2026-12-20T16:12:00Z",
  "execution_location": "EDGE",
  "offload_policy": "latency_first",
  "rule_version": "v1",
  "payload_bytes": 284,
  "sensores": {
    "temperatura_c": 38.6,
    "umidade_pct": 54.2,
    "pressao_hpa": 1011.4
  },
  "telemetria_execucao": {
    "latencia_ms": 18.4,
    "cpu_pct": 42.0,
    "bateria_pct": 87.5
  }
}

7. Implementação do Contrato no Módulo common e Fluxo do Payload

Organização do pacote ufersa.ic.common em common/src/main/java/ufersa/ic/common/:

ExecutionLocation.java: enum LOCAL, EDGE, CLOUD.

TelemetryEvent.java: record imutável com @JsonIgnoreProperties(ignoreUnknown = true), @JsonProperty em snake_case, SensorReadings e ExecutionTelemetry.

EventCodec.java: ObjectMapper com JavaTimeModule, SNAKE_CASE e ISO-8601 UTC (toJson / fromJson).

Fluxo do payload: trafega em memória no produtor, fica persistido nas partições do Kafka e é desserializado pelos workers (exemplos opcionais em common/src/test/resources/ ou docs/).

mvn -pl common clean install
