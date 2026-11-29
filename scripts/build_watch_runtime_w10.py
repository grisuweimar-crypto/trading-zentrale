#!/usr/bin/env python3
"""Build the compact public runtime transport for Depot-Watch consumption."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from time import perf_counter

from scanner.research.decision_layer.current_evidence import DEFAULT_ARCHIVE
from scanner.research.decision_layer.evidence_archive import archive_sha256, load_evidence_archive
from scanner.research.decision_layer.public_long_reference import (
    build_public_long_reference,
    public_long_reference_csv,
)
from scanner.research.decision_layer.public_flat_reference import (
    build_public_flat_reference,
    public_flat_reference_csv,
)
from scanner.research.decision_layer.watch_runtime import (
    DEFAULT_RUNTIME_DIR,
    build_watch_runtime,
    write_watch_runtime,
)


DEFAULT_CURRENT = "artifacts/research/current_decision_packets_7a.json"
DEFAULT_W10 = "artifacts/research/decision_snapshot_w10.json"
DEFAULT_DAILY = "artifacts/research/daily_research.json"
PUBLIC_LONG_JSON = "public_long_reference.json"
PUBLIC_LONG_CSV = "public_long_reference.csv"
PUBLIC_FLAT_JSON = "public_flat_reference.json"
PUBLIC_FLAT_CSV = "public_flat_reference.csv"


def _load(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"expected JSON object: {path}")
    return value


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--current", default=DEFAULT_CURRENT)
    parser.add_argument("--archive", default=DEFAULT_ARCHIVE)
    parser.add_argument("--w10-manifest", default=DEFAULT_W10)
    parser.add_argument("--daily", default=DEFAULT_DAILY)
    parser.add_argument("--output-dir", default=DEFAULT_RUNTIME_DIR)
    parser.add_argument(
        "--elliott-6h-source",
        type=Path,
        help="Optional W10-frozen decision_elliott_6h_source_v1 for public long reference.",
    )
    args = parser.parse_args()

    started = perf_counter()
    def progress(stage: str) -> None:
        # Runtime can exceed 20 minutes with full historical retention.
        # Emit phase boundaries immediately without changing any data.
        print(f"WATCH_RUNTIME_STAGE {stage} elapsed_s={perf_counter() - started:.1f}", flush=True)

    progress("start")
    root = args.root.resolve()
    current_path = root / args.current
    archive_path = root / args.archive
    w10_path = root / args.w10_manifest
    daily_path = root / args.daily
    output_dir = root / args.output_dir
    elliott_source_path = args.elliott_6h_source
    if elliott_source_path is not None and not elliott_source_path.is_absolute():
        elliott_source_path = root / elliott_source_path

    current = _load(current_path)
    w10 = _load(w10_path)
    daily = _load(daily_path)
    elliott_6h_source = _load(elliott_source_path) if elliott_source_path is not None else None
    progress("load_archive_start")
    if archive_sha256(archive_path) != w10["stages"]["phase7a_archive"]["artifact_sha256"]:
        raise ValueError("watch_runtime_original_archive_digest_mismatch")
    packets, archive_metadata = load_evidence_archive(archive_path, missing_ok=False)
    progress("load_archive_done")
    manifest, shards = build_watch_runtime(
        current_packet_set=current,
        archive_packets=packets,
        w10_manifest=w10,
    )
    progress("build_runtime_done")
    write_watch_runtime(output_dir, manifest=manifest, shards=shards)
    progress("write_shards_done")
    progress("build_public_long_start")
    public_long = build_public_long_reference(
        daily,
        packets,
        elliott_6h_source=elliott_6h_source,
    )
    if str(public_long["snapshot_id"]) != str(manifest["snapshot_id"]):
        raise ValueError("public_long_reference_snapshot_mismatch")
    (output_dir / PUBLIC_LONG_JSON).write_text(
        json.dumps(public_long, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    (output_dir / PUBLIC_LONG_CSV).write_text(
        public_long_reference_csv(public_long),
        encoding="utf-8",
    )

    progress("build_public_long_done")
    progress("build_public_flat_start")
    public_flat = build_public_flat_reference(
        daily,
        packets,
        elliott_6h_source=elliott_6h_source,
    )
    if str(public_flat["snapshot_id"]) != str(manifest["snapshot_id"]):
        raise ValueError("public_flat_reference_snapshot_mismatch")
    (output_dir / PUBLIC_FLAT_JSON).write_text(
        json.dumps(public_flat, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    (output_dir / PUBLIC_FLAT_CSV).write_text(
        public_flat_reference_csv(public_flat),
        encoding="utf-8",
    )

    progress("build_public_flat_done")
    sizes = {
        path.name: path.stat().st_size
        for path in sorted(output_dir.glob("shard_*.json"))
    }
    print(json.dumps({
        "status": "ok",
        "snapshot_id": manifest["snapshot_id"],
        "symbol_count": manifest["symbol_count"],
        "packet_count": manifest["packet_count"],
        "archive_status": archive_metadata.get("status"),
        "runtime_manifest": str(output_dir / "manifest.json"),
        "public_long_reference_json": str(output_dir / PUBLIC_LONG_JSON),
        "public_long_reference_csv": str(output_dir / PUBLIC_LONG_CSV),
        "public_long_reference_rows": public_long["row_count"],
        "public_flat_reference_json": str(output_dir / PUBLIC_FLAT_JSON),
        "public_flat_reference_csv": str(output_dir / PUBLIC_FLAT_CSV),
        "public_flat_reference_rows": public_flat["row_count"],
        "elliott_review_context_integration_enabled": elliott_6h_source is not None,
        "max_shard_bytes": max(sizes.values(), default=0),
        "total_shard_bytes": sum(sizes.values()),
        "private_position_data_included": False,
    }, sort_keys=True))
    progress("finished")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
