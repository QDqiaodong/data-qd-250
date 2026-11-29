"""内存计量子进程：tracemalloc 从构造网关之前开始，输出净峰值。

用法: gateway_memory_child.py <project_dir>
打印 ``PEAK=<字节>``、``EARLY=<先读完的订阅数>``、``LATE=<迟到订阅取到的条数>``、
``ELAPSED=<秒>``；断言交付计费恰为 2 MiB、净峰值低于 10 MiB、耗时低于 15 秒。
"""

import sys
import time
import tracemalloc

MESSAGE_SIZE = 64 * 1024


def _feed(gateway, pack_fragment, flow, seq, message):
    """把一条消息切成 1152 字节以内的分片依次送入网关。"""
    total = len(message)
    offset = 0
    last = None
    while offset < total:
        end = min(offset + 1152, total)
        if end != total:
            end -= end % 32
        last = gateway.receive(
            pack_fragment(flow, seq, total, offset, message[offset:end]))
        offset = end
    return last


def main():
    project_dir = sys.argv[1]
    sys.path.insert(0, project_dir)
    from egress import TelemetryGateway, pack_fragment

    started = time.perf_counter()
    tracemalloc.start()
    baseline = tracemalloc.take_snapshot()          # 构造网关之前

    gateway = TelemetryGateway(
        {1}, delivery_budget=2 * 1024 * 1024,
        delivery_slots=32, replay_limit=32)
    handles = [gateway.subscribe({1}) for _ in range(64)]

    for index in range(32):
        body = bytes([index]) * MESSAGE_SIZE
        assert _feed(gateway, pack_fragment, 1, index + 1, body) \
            == (index + 1, 1, index + 1)
    assert gateway.buffered_bytes() == 2 * 1024 * 1024

    early = 0
    for handle in handles[:-1]:
        while True:
            item = gateway.peek(handle)
            if item is None:
                break
            assert len(item[3]) == MESSAGE_SIZE
            gateway.ack(handle, item[0])
        early += 1
    assert gateway.buffered_bytes() == 2 * 1024 * 1024

    tail_handle = handles[-1]
    read = 0
    while True:
        item = gateway.peek(tail_handle)
        if item is None:
            break
        assert item[3] == bytes([item[2] - 1]) * MESSAGE_SIZE
        gateway.ack(tail_handle, item[0])
        read += 1
    assert read == 32
    assert gateway.buffered_bytes() == 2 * 1024 * 1024

    for handle in handles:
        gateway.unsubscribe(handle)
    late = gateway.subscribe({1}, replay=32)
    late_ids = []
    while True:
        item = gateway.peek(late)
        if item is None:
            break
        late_ids.append(item[0])
        gateway.ack(late, item[0])
    assert late_ids == sorted(late_ids)

    snapshot = tracemalloc.take_snapshot()
    net_peak = sum(stat.size_diff for stat in snapshot.compare_to(baseline, "filename")
                   if stat.size_diff > 0)
    elapsed = time.perf_counter() - started
    print(f"PEAK={net_peak}")
    print(f"EARLY={early}")
    print(f"LATE={len(late_ids)}")
    print(f"ELAPSED={elapsed:.3f}")
    assert net_peak < 10 * 1024 * 1024
    assert len(late_ids) == 32
    assert elapsed < 15


if __name__ == "__main__":
    main()
