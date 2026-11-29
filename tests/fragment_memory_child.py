"""内存计量子进程：tracemalloc 从构造接收端之前开始，输出净峰值。

用法: fragment_memory_child.py <project_dir>
打印 ``PEAK=<字节>``、``UNFINISHED=<流数>``、``ELAPSED=<秒>``，
断言净峰值低于 8 MiB、其余 255 个流只有尾部区间、总耗时低于 10 秒。
"""

import sys
import time
import tracemalloc


def main():
    project_dir = sys.argv[1]
    sys.path.insert(0, project_dir)
    from egress import FragmentReceiver, pack_fragment

    flows = 256
    msg_size = 256 * 1024
    tail = 32
    started = time.perf_counter()
    tracemalloc.start()
    baseline = tracemalloc.take_snapshot()          # 构造接收端之前
    recv = FragmentReceiver(set(range(1, flows + 1)))

    # 每条 256 KiB 消息只到达最后 32 字节；用 translate 快速造确定性内容。
    for flow in range(1, flows + 1):
        base = (flow * 13 + msg_size - tail) % 256
        table = bytes((base + value) % 256 for value in range(256))
        payload = bytes(range(256))[:tail].translate(table)
        assert recv.receive(
            pack_fragment(flow, 1, msg_size, msg_size - tail, payload)) is None

    # 只把流 1 按 64 字节片逆序补齐；第一片与已收尾部重叠 32 字节。
    table1 = bytes((13 + value) % 256 for value in range(256))
    full = (bytes(range(256)) * ((msg_size + 255) // 256))[:msg_size].translate(table1)
    delivered = None
    for start in range(msg_size - 64, -1, -64):
        end = min(start + 64, msg_size)
        delivered = recv.receive(
            pack_fragment(1, 1, msg_size, start, full[start:end]))
    assert delivered is not None
    out_flow, out_seq, message = delivered
    assert (out_flow, out_seq) == (1, 1) and message == full

    unfinished = 0
    for flow in range(2, flows + 1):
        complete, ranges = recv.report(flow, 1)
        assert complete is False
        assert ranges == ((msg_size - tail, msg_size),), (flow, ranges)
        unfinished += 1

    snapshot = tracemalloc.take_snapshot()
    net_peak = sum(stat.size_diff for stat in snapshot.compare_to(baseline, "filename")
                   if stat.size_diff > 0)
    elapsed = time.perf_counter() - started
    print(f"PEAK={net_peak}")
    print(f"UNFINISHED={unfinished}")
    print(f"ELAPSED={elapsed:.3f}")
    assert net_peak < 8 * 1024 * 1024
    assert unfinished == flows - 1
    assert elapsed < 10


if __name__ == "__main__":
    main()
