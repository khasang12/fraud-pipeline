"""Flink job: transactions + labels in, decisions + alerts + dead letters out."""

from __future__ import annotations

import os
from typing import Any

from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import (
    CheckpointingMode,
    KeyedCoProcessFunction,
    OutputTag,
    ProcessFunction,
    RuntimeContext,
    StreamExecutionEnvironment,
)
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetResetStrategy,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor

from contracts import TOPICS, ContractError, DeadLetter, Label, Transaction, parse_iso
from job import decision, model
from job.detectors import DETECTORS, load_blacklist

SERVICE = "flink-job"
DLQ = OutputTag("dlq", Types.STRING())
ALERTS = OutputTag("alerts", Types.STRING())


class Parse(ProcessFunction):  # type: ignore[misc]
    def __init__(self, cls: type[Transaction] | type[Label], topic: str) -> None:
        self.cls, self.topic = cls, topic

    def process_element(self, value: str, ctx: ProcessFunction.Context) -> Any:
        try:
            yield self.cls.from_json(value)
        except ContractError as e:
            yield DLQ, DeadLetter.of(self.topic, value, str(e), SERVICE).to_json()


class EventTime(TimestampAssigner):  # type: ignore[misc]
    def extract_timestamp(self, value: Transaction | Label, record_timestamp: int) -> int:
        return int(parse_iso(value.event_time).timestamp() * 1000)


class FraudFunction(KeyedCoProcessFunction):  # type: ignore[misc]
    """Per card: run every detector, score, decide. Labels feed the model."""

    def open(self, ctx: RuntimeContext) -> None:
        load_blacklist(os.environ.get("BLACKLIST_FILE", ""))
        ttl = StateTtlConfig.new_builder(Time.hours(24)).build()
        self.state = {}
        for name in DETECTORS:
            desc = ValueStateDescriptor(name, Types.PICKLED_BYTE_ARRAY())
            desc.enable_time_to_live(ttl)
            self.state[name] = ctx.get_state(desc)

    def process_element1(self, txn: Transaction, ctx: KeyedCoProcessFunction.Context) -> Any:
        alerts = []
        for name, detect in DETECTORS.items():
            # PICKLED_BYTE_ARRAY state stores any picklable Python value as-is.
            hit, new_state = detect(txn, self.state[name].value())
            self.state[name].update(new_state)
            if hit is not None:
                alerts.append(hit)
        result = decision.decide(txn, alerts, model.score(txn), model.MODEL_VERSION)
        yield result.to_json()
        for a in alerts:
            yield ALERTS, a.to_json()

    def process_element2(self, label: Label, ctx: KeyedCoProcessFunction.Context) -> Any:
        model.learn(label)
        return iter(())


def source(bootstrap: str, topic: str) -> KafkaSource:
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap)
        .set_topics(topic)
        .set_group_id(f"flink-{topic}")
        .set_starting_offsets(KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST))
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def sink(bootstrap: str, topic: str) -> KafkaSink:
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        # At-least-once, not exactly-once: transactional writes would hold every decision
        # until the next checkpoint (10 s) and break the 200 ms budget.
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def parsed(env: StreamExecutionEnvironment, bootstrap: str, name: str, cls: type) -> Any:
    topic = TOPICS[name]
    raw = env.from_source(source(bootstrap, topic), WatermarkStrategy.no_watermarks(), f"kafka-{name}")
    stream = raw.process(Parse(cls, topic)).name(f"parse-{name}")
    watermarks = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(5))
        .with_idleness(Duration.of_seconds(30))
        .with_timestamp_assigner(EventTime())
    )
    return stream.assign_timestamps_and_watermarks(watermarks), stream.get_side_output(DLQ)


def main() -> None:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(int(os.environ.get("FLINK_PARALLELISM", "1")))
    env.enable_checkpointing(10_000, CheckpointingMode.AT_LEAST_ONCE)

    txns, txn_dlq = parsed(env, bootstrap, "transactions", Transaction)
    labels, label_dlq = parsed(env, bootstrap, "labels", Label)

    decisions = (
        txns.connect(labels)
        .key_by(lambda t: t.card_id, lambda lbl: lbl.card_id, key_type=Types.STRING())
        .process(FraudFunction(), output_type=Types.STRING())
        .name("fraud")
    )
    decisions.sink_to(sink(bootstrap, TOPICS["decisions"])).name("sink-decisions")
    decisions.get_side_output(ALERTS).sink_to(sink(bootstrap, TOPICS["alerts"])).name("sink-alerts")
    txn_dlq.union(label_dlq).sink_to(sink(bootstrap, TOPICS["dlq"])).name("sink-dlq")

    env.execute("fraud-pipeline")


if __name__ == "__main__":
    main()
