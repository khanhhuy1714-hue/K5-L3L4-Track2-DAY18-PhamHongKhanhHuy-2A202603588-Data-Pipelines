"""Lab 18 exercises for the local LogiX-VN pipeline."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """Compare the latest shipment snapshot with the ordered CDC history."""
    path = seed_path if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    shipments = json.loads(path.read_text(encoding="utf-8"))
    db = SourceDatabase()
    slot = "logix_m1_slot"
    db.create_replication_slot(slot, start_lsn=0)
    for shipment in shipments:
        db.insert_shipment(shipment)

    statuses = ("IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED")
    for step, status in enumerate(statuses, start=1):
        db.update_shipment_status(hop_shipment_id, status, 1764660000000 + step * 1000000)
    db.hard_delete_shipment(delete_shipment_id, 1764664000000)

    batch = db.extract_nightly_batch()
    batch_ids = [row["shipment_id"] for row in batch]
    deletes = []
    tombstones = []
    hop_statuses = []
    for event in db.read_cdc_events(slot, include_tombstones=True, advance_slot=True):
        key, value = event["key"], event["value"]
        if value is None:
            if key == delete_shipment_id:
                tombstones.append(event)
            continue
        if key == delete_shipment_id and value["op"] == "d":
            deletes.append(event)
        if key == hop_shipment_id and value["after"] is not None:
            hop_statuses.append(value["after"]["status"])

    return {
        "batch_shipment_ids": batch_ids,
        "batch_saw_delete": delete_shipment_id in batch_ids,
        "batch_saw_intermediate_failed": any(
            row["shipment_id"] == hop_shipment_id and row["status"] == "DELIVERY_FAILED"
            for row in batch
        ),
        "cdc_delete_events": deletes,
        "tombstone_events": tombstones,
        "cdc_hop_statuses": hop_statuses,
    }


def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """Commit the shipment and its outbox event in the same transaction."""
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Simulated failure between shipment and outbox writes")
        db.insert_outbox_event({
            "id": event_id,
            "aggregatetype": "Shipment",
            "aggregateid": order["shipment_id"],
            "type": event_type,
            "payload": order,
        })
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """Route events for the same aggregate to the same partition."""
    payload = outbox_record["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    return broker.produce(
        topic=f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}",
        key=str(outbox_record["aggregateid"]),
        value=payload,
        headers={"event_id": outbox_record["id"], "event_type": outbox_record["type"]},
    )


def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """Apply CDC records before committing the offsets for the batch."""
    merge = sink.mode == "merge"
    write_shipment = sink.upsert_shipment if merge else sink.append_shipment
    processed = 0
    next_offsets: dict[int, int] = {}
    for message in broker.poll_ordered_by_lsn(topic, group_id):
        value = message.value
        if value is not None:
            op = value["op"]
            if op in ("c", "u", "r"):
                row = value["after"]
                write_shipment(
                    row["shipment_id"], row["depot_id"], row["cod_amount_vnd"],
                    row["status"], int(value["lsn"]),
                )
            elif op == "d" and merge:
                before = value.get("before") or {}
                sink.delete_shipment(before.get("shipment_id", message.key), int(value["lsn"]))

        next_offset = message.offset + 1
        next_offsets[message.partition] = max(next_offsets.get(message.partition, 0), next_offset)
        processed += 1
        if processed == crash_after_n:
            raise SimulatedCrashError(f"Consumer crashed after {processed} messages")

    for partition, next_offset in next_offsets.items():
        broker.commit_offset(topic, group_id, partition, next_offset)
    return processed


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """Compare merge and append sinks with and without an interrupted batch."""
    path = events_path if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"
    events = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    topic = "logix.public.cod_shipments"
    group = "cod-settlement"

    def run(mode: str, crash_at: Optional[int] = None) -> tuple[int, int, str]:
        broker = LocalKafkaBroker()
        broker.create_topic(topic, num_partitions=6)
        for event in events:
            broker.produce(topic, key=event["key"], value=event["value"])
        sink = CodSinkTable(mode=mode)
        try:
            consume_batch_with_sink(broker, topic, group, sink, crash_after_n=crash_at)
        except SimulatedCrashError:
            consume_batch_with_sink(broker, topic, group, sink)
        return sink.row_count(), sink.total_cod_vnd(), sink.sha256_checksum()

    golden = run("merge")
    merge = run("merge", crash_after_n)
    append_baseline = run("append")
    append = run("append", crash_after_n)
    return {
        "golden_count": golden[0],
        "golden_total_cod_vnd": golden[1],
        "golden_sha256": golden[2],
        "merge_count": merge[0],
        "merge_total_cod_vnd": merge[1],
        "merge_sha256": merge[2],
        "merge_matches_golden": merge == golden,
        "append_count": append[0],
        "append_total_cod_vnd": append[1],
        "append_sha256": append[2],
        "append_corrupted": append != golden,
        "append_baseline_count": append_baseline[0],
        "append_baseline_total_cod_vnd": append_baseline[1],
        "append_baseline_sha256": append_baseline[2],
        "replay_extra_rows": append[0] - append_baseline[0],
    }


def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """Measure WAL lag during a pause, then recover and reclaim WAL."""
    db = SourceDatabase()
    slot = "logix_cod_slot"
    db.create_replication_slot(slot, start_lsn=0)
    db.pause_connector(slot)
    db.write_noise_events(count=noise_writes, bytes_each=4096)
    lag_while_paused = db.get_slot_lag_bytes(slot)

    db.resume_connector(slot)
    db.emit_heartbeat(slot)
    lag_after_heartbeat = db.get_slot_lag_bytes(slot)

    db.drop_replication_slot(slot)
    db.reclaim_wal()
    return {
        "lag_while_paused_bytes": lag_while_paused,
        "alert_triggered": lag_while_paused > wal_alert_threshold_bytes,
        "lag_after_heartbeat_bytes": lag_after_heartbeat,
        "retained_wal_after_drop_bytes": db.total_retained_wal_bytes(),
    }


def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """Check the lab's BACKWARD rules before registering a candidate."""
    previous = registry.get_latest_schema(subject)
    breaking_fields = []
    reasons = []
    if previous is not None:
        previous_fields = {field["name"]: field for field in previous["fields"]}
        for field in candidate_schema["fields"]:
            name = field["name"]
            old_field = previous_fields.get(name)
            if old_field is None:
                if field.get("required", False) and "default" not in field:
                    breaking_fields.append(name)
                    reasons.append(f"{name}: new required field has no default")
            elif field["type"] != old_field["type"]:
                breaking_fields.append(name)
                reasons.append(f"{name}: type changed from {old_field['type']} to {field['type']}")

    compatible = not breaking_fields
    version = registry.register_raw(subject, candidate_schema) if compatible else None
    return {
        "compatible": compatible,
        "registered_version": version,
        "breaking_fields": breaking_fields,
        "reasons": reasons,
    }


def main() -> None:
    """Run a local smoke check for all five milestones."""
    print("=== LAB 18 Smoke Run ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("Smoke run finished.")


if __name__ == "__main__":
    main()
