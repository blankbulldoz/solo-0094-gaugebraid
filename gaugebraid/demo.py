"""Deterministic block I/O samples for reproducing operator workloads."""


def batch(sequence, count=128, *, tick=0, noise=0):
    operations = ("read", "write", "flush")
    return {"sequence": sequence, "samples": [
        {"tick": tick + (index % 64), "operation": operations[index % 3],
         "micros": 32 + (index * 67 + noise * 251) % 4096 + (24_000 if index % 97 == 0 else 0)}
        for index in range(count)]}
