from dataclasses import asdict

from .batches import json_bytes


def encode_frame(mark, source, batch, revision):
    return json_bytes({"frame": mark, "probe": source, "sequence": batch.sequence,
                       "revision": revision, "digest": batch.digest,
                       "samples": [asdict(sample) for sample in batch.samples]}) + b"\n"
