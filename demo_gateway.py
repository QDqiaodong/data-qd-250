"""确定性演示：遥测网关的发布、回放订阅、逐订阅确认与发布背压。

不真正发包：用 ``FragmentEgress`` 生成真实 UDP 负载，按脚本只放行部分
分片，从而同时观察「完整消息已在网关发布」「订阅者稍后读取」「发送端
等待完成报告」三件事。
"""

from egress import (FragmentEgress, PublishFull, TelemetryGateway,
                    decode_fragment, pack_fragment)


def _fragment_offsets(datagram):
    _, _, _, offset, content = decode_fragment(datagram)
    return offset, offset + len(content)


def main():
    # 交付侧只放 3 条 32 字节记录；回放窗口至多 3 条。
    gateway = TelemetryGateway({1, 2, 3}, delivery_budget=96,
                               delivery_slots=3, replay_limit=3)
    msg1 = bytes(range(32))
    msg2 = bytes(range(32, 64))
    msg3 = bytes(range(64, 96))
    print("发布流1#1", gateway.receive(pack_fragment(1, 1, 32, 0, msg1)))
    print("发布流2#1", gateway.receive(pack_fragment(2, 1, 32, 0, msg2)))
    print("发布流1#2", gateway.receive(pack_fragment(1, 2, 32, 0, msg3)))

    live3 = gateway.subscribe({3})                 # 只关心流3 的实时订阅
    flow1 = gateway.subscribe({1}, replay=2)       # 回放最近两条流1 历史
    print("新订阅流1 首条待确认", gateway.peek(flow1)[:3],
          "交付侧计费", gateway.buffered_bytes())

    # 发送端把一条 64 字节消息切成两个 32 字节分片；路径上限 46。
    big = bytes((index * 7 + 3) % 256 for index in range(64))
    egress = FragmentEgress({3: 512}, {3: 46})
    seq = egress.enqueue(3, big)
    egress.enqueue(3, b"queued-next-message-on-flow-3")

    sent = []
    while egress.send_next(lambda d: (sent.append(d), len(d))[1]) is not None:
        pass
    print("发送端首轮分片区间", [_fragment_offsets(d) for d in sent])

    gateway.receive(sent[0])                       # 首片到达，占满交付侧
    print("首片到达后交付侧计费", gateway.buffered_bytes())
    try:
        gateway.receive(sent[1])                   # 末片补齐但放不下
    except PublishFull:
        print("末片发布 PublishFull，报告仍为", gateway.report(3, seq))

    # 把实际报告交回发送端：只补发缺口，且完成报告前下一条仍发不出。
    egress.feedback(3, seq, gateway.report(3, seq))
    repair = []
    while egress.send_next(lambda d: (repair.append(d), len(d))[1]) is not None:
        pass
    print("补发区间", [_fragment_offsets(d) for d in repair],
          "下一条可发？", egress.send_next(len) is not None)

    # 流1 订阅确认最早一条，腾出容量后原样重试同一末片。
    gateway.ack(flow1, gateway.peek(flow1)[0])
    print("确认后交付侧计费", gateway.buffered_bytes())
    print("重试末片", gateway.receive(sent[1]))
    gateway.receive(sent[1])                       # 旧末片不再发布，保持已交付

    item = gateway.peek(live3)
    print("流3 实时订阅读到", item[:3], "正文一致？", item[3] == big)

    # 完成报告送达，发送端才取得下一序号的发送资格。
    egress.feedback(3, seq, gateway.report(3, seq))
    follow = []
    while egress.send_next(lambda d: (follow.append(d), len(d))[1]) is not None:
        pass
    rebuilt = b"".join(d[4] for d in sorted(
        (decode_fragment(g) for g in follow), key=lambda x: x[3]))
    print("完成报告后发送端放出下一条", rebuilt)

    # 逐订阅确认：新订阅回放当前窗口，按发布编号升序读取。
    late = gateway.subscribe({1, 3}, replay=3)
    while True:
        item = gateway.peek(late)
        if item is None:
            break
        print("迟到订阅读到发布", item[:3])
        gateway.ack(late, item[0])


if __name__ == "__main__":
    main()
