# OTLP Source with Kafka Buffer End-to-End Test

This end-to-end test verifies that the `otlp` source works with the `kafka` buffer.

The `otlp` source receives traces, metrics, and logs on a single gRPC endpoint and
writes the raw OTLP export requests to a single Kafka topic with a
`data_prepper_event_type` record header. On consumption, Data Prepper uses that
header to decode each message as the correct event type. The pipeline then routes
each event by `getEventType()` to a signal-specific OpenSearch index.

The test sends all three signals to the single endpoint, then verifies in OpenSearch
that each signal landed only in its own index with the expected contents.

## Running the test

```shell
./gradlew :e2e-test:otlp-kafka:otlpKafkaEndToEndTest
```
