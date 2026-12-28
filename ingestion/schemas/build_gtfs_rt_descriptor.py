"""Build the GTFS-Realtime protobuf descriptor set used by Spark's from_protobuf (bronze).

Run once, from the repo root, whenever gtfs-realtime-bindings is upgraded:
    python ingestion/schemas/build_gtfs_rt_descriptor.py
Writes ingestion/schemas/gtfs-realtime.desc (binary; committed to the repo).
The Python package is only a build-time tool here; Databricks needs just the .desc file.
"""
from pathlib import Path

from google.protobuf import descriptor_pb2
from google.transit import gtfs_realtime_pb2

OUT = Path(__file__).resolve().parent / "gtfs-realtime.desc"


def build() -> bytes:
    fds = descriptor_pb2.FileDescriptorSet()
    gtfs_realtime_pb2.DESCRIPTOR.CopyToProto(fds.file.add())
    for dep in gtfs_realtime_pb2.DESCRIPTOR.dependencies:      # none today; kept for safety
        dep.CopyToProto(fds.file.add())
    return fds.SerializeToString()


if __name__ == "__main__":
    data = build()
    OUT.write_bytes(data)
    print(f"Wrote {OUT.name}: {len(data)} bytes, package '{gtfs_realtime_pb2.DESCRIPTOR.package}'")
