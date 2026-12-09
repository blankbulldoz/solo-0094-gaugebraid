from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from threading import Barrier

from .demo import batch


def drive(client, probes, iterations, size, *, workers=None):
    """Run one continuous producer per probe and keep client-side measurements."""
    ready = Barrier(len(probes))
    workers = workers or len(probes)

    def producer(probe):
        last = client.get(f"/probes/{probe}")["last"]
        first = last["sequence"] + 1 if last else 1
        ready.wait(timeout=10)
        return [client.exchange(f"/probes/{probe}/batches", batch(sequence, size, noise=ordinal))
                for ordinal, sequence in enumerate(range(first, first + iterations))]

    with ThreadPoolExecutor(max_workers=workers) as pool:
        runs = list(pool.map(producer, probes))
    observations = [row for run in runs for row in run]
    durations = sorted(row[2] for row in observations)
    return {"status": dict(Counter(row[0] for row in observations)),
            "revisions": dict(Counter(row[1]["revision"] for row in observations if row[0] == 201)),
            "p95_ms": round(durations[ceil(len(durations) * .95) - 1], 3),
            "worst_ms": round(max(durations), 3),
            "accepted_samples": sum(row[1]["samples"] for row in observations if row[0] == 201)}
