"""无人值守磁盘成本场景：独立测试进程，自采样 /proc/self/io。

31 个流各留存 4 条 8192 字节报文且第一条结果不明（保持待核对）；
第 32 个流连续成功入队并发送 1100 条 8192 字节的不同报文。
每次公开调用结束后测量整个状态目录常规文件逻辑大小合计；
1100 次入队与发送的写入量以 wchar 与 write_bytes 增量中较大者为准。
最后重开目录，核对最早一条待核对报文（未接收）并验证该流 FIFO 继续可用。
结果以一行 JSON 打到标准输出。

用法: durable_cost_child.py <project_dir> <state_dir>
"""

import json
import os
import sys

FRAME = 8192
MESSAGES = 1100
DIR_CAP = 8 * 1024 * 1024


def dir_size(path):
    total = 0
    for entry in os.scandir(path):
        if entry.is_file():
            total += entry.stat().st_size
    return total


def read_io():
    values = {}
    with open("/proc/self/io", encoding="ascii") as fh:
        for line in fh:
            key, _, rest = line.partition(":")
            values[key.strip()] = int(rest.strip())
    return values


def payload(i, j):
    return i.to_bytes(2, "big") + j.to_bytes(4, "big") + bytes([i % 250 + 1]) * (FRAME - 6)


def main():
    project_dir, state_dir = sys.argv[1:3]
    sys.path.insert(0, project_dir)
    from egress import DeliveryUncertain, DurableEgress

    quanta = {f"f{i}": 8192 for i in range(32)}
    eg = DurableEgress(state_dir, quanta)
    peak = dir_size(state_dir)

    def check():
        nonlocal peak
        size = dir_size(state_dir)
        assert size <= DIR_CAP, f"目录占用 {size} 超过 8 MiB"
        peak = max(peak, size)

    first = {}

    def bad_sink(flow, attempt_id, data):
        raise RuntimeError("simulated uncertain outcome")

    for i in range(31):
        flow = f"f{i}"
        head = payload(i, 0)
        first[flow] = head
        eg.enqueue(flow, head)
        check()
        try:
            eg.send_next(bad_sink)
        except DeliveryUncertain:
            pass
        check()
        for j in range(1, 4):
            eg.enqueue(flow, payload(i, j))
            check()
    assert len(eg.uncertain()) == 31

    before = read_io()
    sent = 0
    for n in range(MESSAGES):
        eg.enqueue("f31", payload(31, n))
        check()
        result = eg.send_next(lambda f, a, p: len(p))
        assert result == ("f31", FRAME), result
        sent += 1
        check()
    after = read_io()
    written = max(after[key] - before[key] for key in ("wchar", "write_bytes"))

    eg.close()
    check()
    eg = DurableEgress(state_dir, quanta)
    recovered = eg.uncertain()
    assert len(recovered) == 31, f"恢复清单条数 {len(recovered)}"
    # 最早一条待核对（编号最小）确认未接收：原报文仍在队首，应最先发出。
    flow, attempt_id = min(recovered.items(), key=lambda item: item[1])
    eg.settle(flow, attempt_id, accepted=False)
    seen = []
    eg.send_next(lambda f, a, p: (seen.append(p), len(p))[1])
    assert seen[0] == first[flow], "未接收的原始队首应最先发出"
    index = int(flow[1:])
    for j in range(1, 4):
        eg.send_next(lambda f, a, p: (seen.append(p), len(p))[1])
        assert seen[-1] == payload(index, j), "该流 FIFO 应继续可用"
    eg.close()
    check()
    print(json.dumps({"peak": peak, "written": written,
                      "recovered": len(recovered), "sent": sent}))


if __name__ == "__main__":
    main()
