"""Deterministic block I/O samples for reproducing operator workloads."""

SLOW_MICROS = 5_000_000
NORMAL_MICROS = 120


def batch(sequence, count=128, *, tick=0, noise=0):
    operations = ("read", "write", "flush")
    return {"sequence": sequence, "samples": [
        {"tick": tick + (index % 64), "operation": operations[index % 3],
         "micros": 32 + (index * 67 + noise * 251) % 4096 + (24_000 if index % 97 == 0 else 0)}
        for index in range(count)]}


def slow_batch(sequence, count=192, *, slow_index=0, base_tick=None, operation="flush"):
    """构造一批以同一探针原始提交顺序排列的样本，并在指定下标放置慢操作。

    慢操作使用显著高于普通样本的 micros，便于值班员在上下文中辨认；事件拍
    在批段内循环取 0..count-1（探针封线默认为零，开放区间为前 16 个拍窗），
    默认慢操作是一次刷盘。
    """
    if base_tick is None:
        base_tick = 0
    operations = ("read", "write", "flush")
    samples = []
    for index in range(count):
        samples.append({
            "tick": base_tick + index,
            "operation": operation if index == slow_index else operations[index % 3],
            "micros": SLOW_MICROS if index == slow_index else NORMAL_MICROS + index % 64,
        })
    return {"sequence": sequence, "samples": samples}
