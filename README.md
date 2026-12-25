# Protótipo Experimental de Offloading Computacional em Sistemas IoT (Lambda vs. Kappa)

Documentação consolidada do protótipo multimódulo em Java desenvolvido para a Iniciação Científica (**PICSA+ — UFERSA**, *Offloading Computacional em Sistemas IoT com Arquiteturas Lambda e Kappa*), seguindo a ordem cronológica em que a arquitetura, a infraestrutura e o contrato de dados foram definidos e validados.

---

## 1. Arquitetura e Visão Geral

O protótipo avalia duas arquiteturas de processamento contínuo para telemetria IoT com decisões de offloading (`LOCAL`, `EDGE`, `CLOUD`):

* **Origem e Borda:** dispositivos IoT (ex.: ESP32, Pico ou simulados) enviam leituras ambientais via MQTT/CoAP para um Gateway de Borda, responsável por pré-processamento leve e decisão inicial de offloading.
* **Arquitetura Lambda (dois ramos):**
  * **Tópico de entrada:** `iot.telemetry.raw`
  * **Speed Layer (`lambda-speed`):** processamento em quase tempo real (janela deslizante/média móvel, detecção de anomalias e `UPSERT` idempotente no PostgreSQL)
  * **Batch Layer (`lambda-batch`):** consolidação histórica em lote e reprocessamento periódico
  * **Serving Layer:** consultas consolidadas sobre `lambda_speed_metrics` e `lambda_batch_aggregates`
* **Arquitetura Kappa (fluxo único + replay):**
  * **Tópico de entrada:** `iot.telemetry.events` (log imutável particionado)
  * **Stream Processing (`kappa`):** processamento contínuo sobre o log gravando em `kappa_state`, com *replay* quando a lógica/versão de regra muda

---

## 2. Infraestrutura Docker (Kafka + PostgreSQL)

* **Broker Kafka (`kafka-proto`):** Apache Kafka 3.9.0 em modo **KRaft** (sem ZooKeeper), configurado para acesso local em `localhost:9092` e controller em `127.0.0.1:9093`.
* **Banco de Dados (`postgres-proto`):** PostgreSQL 16 com banco `offloading_proto`, credenciais `proto` e volume persistente (`postgres_data`).

```fish
docker compose up -d
docker compose ps -a
```

---

## 3. Configuração Maven Multimódulo

* **Raiz (`prototipo/pom.xml`):** `groupId` `ufersa.ic`, `version` `1.0-SNAPSHOT`, `packaging` `pom`, Java 21 e gerenciamento centralizado de dependências (`kafka-clients` `3.9.0`, `jackson-*` `2.18.2`, `postgresql` `42.7.5`, `slf4j-simple` `2.0.16`).
* **Módulos:**
  * `common`: herda `ufersa.ic:prototipo`, contém o contrato compartilhado e dependências Jackson + JSR-310.
  * `lambda-speed`: herda `ufersa.ic:prototipo`, depende de `ufersa.ic:common`, `kafka-clients` e `postgresql`.

```text
prototipo/
├── pom.xml
├── docker-compose.yml
├── common/
│   ├── pom.xml
│   └── src/
│       └── main/java/ufersa/ic/common/
│           ├── ExecutionLocation.java
│           ├── TelemetryEvent.java
│           └── EventCodec.java
└── lambda-speed/
    ├── pom.xml
    └── src/
        └── main/java/ufersa/ic/speed/
```

> A pasta `target/` é gerada pelo Maven e não deve ser editada manualmente.

---

## 4. Tópicos Kafka

Os tópicos foram padronizados com **3 partições** e **fator de replicação 1**:

* `iot.telemetry.raw` (3 partições, RF 1)
* `iot.telemetry.events` (3 partições, RF 1)

```fish
docker exec -it kafka-proto /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe
```

---

## 5. Tabelas PostgreSQL

No banco `offloading_proto` (schema `public`, owner `proto`), as três tabelas estão criadas e validadas:

* `lambda_speed_metrics`: chave primária `event_id`, `device_id`, `task_id`, `execution_location`, `ingest_ts`, `processed_ts`, `payload_bytes`, `rolling_avg`, `is_anomaly`.
* `lambda_batch_aggregates`: chave composta `(device_id, execution_location, window_start)`, `event_count`, `total_payload_bytes`, `avg_sensor_value`.
* `kappa_state`: chave primária `event_id`, `device_id`, `task_id`, `execution_location`, `rule_version`, `ingest_ts`, `payload_bytes`, `is_anomaly`.

```fish
docker exec -i postgres-proto psql -U proto -d offloading_proto -c "\dt"
```

---

## 6. Contrato de Mensagem (JSON)

Payload comum em `snake_case` alinhado ao fluxo de borda, telemetria e versionamento de regras:

```json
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
```

O payload não é um arquivo de código Java

---

## 7. Classes do Módulo `common`

Endereço base: `common/src/main/java/ufersa/ic/common/`

* **`ExecutionLocation.java`**: enum fechado (`LOCAL`, `EDGE`, `CLOUD`) para representar o destino de execução.
* **`TelemetryEvent.java`**: `record` imutável com `@JsonIgnoreProperties(ignoreUnknown = true)` e anotações `@JsonProperty` em `snake_case`, incluindo os sub-records `SensorReadings` (`temperatura_c`, `umidade_pct`, `pressao_hpa`) e `ExecutionTelemetry` (`latencia_ms`, `cpu_pct`, `bateria_pct`).
* **`EventCodec.java`**: encapsula um `ObjectMapper` com `JavaTimeModule`, `PropertyNamingStrategies.SNAKE_CASE` e `WRITE_DATES_AS_TIMESTAMPS = false` (ISO-8601 UTC), expondo `toJson` e `fromJson`.

```fish
mvn -pl common clean install
```

---

## Speed Layer (`lambda-speed` / `SpeedWorker`)

O módulo `lambda-speed` implementa o processamento de baixa latência da arquitetura Lambda para telemetria clínica de pacientes (`patient_id`, `device_id` e `sinais_vitais`), consumindo o tópico Kafka `iot.telemetry.raw` e persistindo métricas consolidadas no PostgreSQL 16 (`offloading_proto.lambda_speed_metrics`).

### Principais características implementadas
- **Contrato compartilhado (`common`):** desserialização JSON via `EventCodec` (`SNAKE_CASE` + `JavaTimeModule`) para `TelemetryEvent`, incluindo `sinais_vitais` e `telemetria_execucao`.
- **Estado por paciente em memória:** janelas deslizantes multivariáveis (`PatientWindowState` / `RollingWindow`) isoladas por `patient_id` (ex.: `pac-01` vs. `pac-02`), calculando médias móveis (como $\text{SpO}_2$ com *fallback* para temperatura).
- **Triagem clínica composta:** avaliação independente com tolerância a campos nulos e emissão de alertas estruturados no log (`spo2_baixo`, `temperatura_alta`, `taquicardia`, entre outros limiares configuráveis por variável de ambiente).
- **Persistência idempotente e commit ordenado:** lotes via `UPSERT` (`INSERT ... ON CONFLICT (event_id) DO UPDATE`), transação JDBC explícita (`conn.commit()`) seguida de `consumer.commitSync()` (semântica *at-least-once* segura, não um 2PC distribuído).
- **Encerramento gracioso:** *shutdown hook* acionando `consumer.wakeup()` para liberar o *poll* e fechar recursos Kafka/JDBC sem perda de lote em curso.

### Validação ponta a ponta e resultados obtidos
1. **Alerta composto e persistência inicial:** o envio de `evt-pac-001` (`pac-01` / `wearable-01`) disparou o alerta clínico com `spo2_baixo(90.5)`, `temperatura_alta(38.4)` e `taquicardia(126)` e gravou `is_anomaly = t`.
2. **Idempotência sob reentrega:** o reenvio de `evt-pac-001` manteve 1 única linha na tabela e atualizou `processed_ts`; como a avaliação ocorre antes do `UPSERT`, a reentrega também entrou na `RollingWindow` em memória do `pac-01` (`90.5`, `90.5`, `97.5` após `evt-pac-002` → média `92.8333...`).
3. **Isolamento por paciente:** o envio de `evt-pac-003` (`pac-02` / `wearable-02`) abriu janela própria (`rolling_avg = 99`, `is_anomaly = f`), sem misturar com o histórico do `pac-01`.

```text
  event_id   |  device_id  | execution_location | payload_bytes |    rolling_avg    | is_anomaly |         processed_ts          
-------------+-------------+--------------------+---------------+-------------------+------------+-------------------------------
 evt-pac-001 | wearable-01 | EDGE               |           320 |              90.5 | t          | 2026-12-25 19:21:18.796877+00
 evt-pac-002 | wearable-01 | EDGE               |           320 | 92.83333333333333 | f          | 2026-12-25 19:22:56.128873+00
 evt-pac-003 | wearable-02 | EDGE               |           320 |                99 | f          | 2026-12-25 19:24:36.135671+00
(3 rows)

