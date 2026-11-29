"""确定性演示：UDP 分片在窄路径下的重组、报告反馈与缺片补发。

不真正发包，用一个确定性的“本地出口”模拟丢包与乱序：发送端交给出口的
UDP 负载先独立解码（!HIII 头），再按脚本决定哪些负载到达接收端，从而
区分“本地出口已接收”与“接收应用拿到完整消息”。
"""

from egress import (FragmentEgress, FragmentReceiver, decode_fragment,
                    pack_fragment)


def main():
    message = bytes((i * 7 + 3) % 256 for i in range(160))
    receiver = FragmentReceiver({1, 2})
    egress = FragmentEgress(quanta={1: 512, 2: 256},
                            packet_limits={1: 78, 2: 78})
    seq = egress.enqueue(1, message)
    egress.enqueue(1, b"next-on-flow-one")
    egress.enqueue(2, b"short-on-flow-two")

    captured = []

    def local_sink(datagram):
        # 本地出口完整接收：只代表这一负载进入了 UDP 出口。
        captured.append(datagram)
        return len(datagram)

    # 首轮发送，观察切分。
    for _ in range(3):
        egress.send_next(local_sink)
    first = [decode_fragment(d) for d in captured]
    print("观察(本地接收)：首轮分片区间",
          [(d[3], d[3] + len(d[4])) for d in first],
          "整包字节", [14 + len(d[4]) for d in first])

    # 模拟乱序丢包：只放行尾片和首片，首片重复一次。
    receiver.receive(captured[2])
    receiver.receive(captured[0])
    receiver.receive(captured[0])
    print("观察(接收报告)：仅尾片+首片时", receiver.report(1, seq))

    # 一个内容冲突的重叠分片：只改已收位置的一个字节，应整片拒绝。
    bad = bytearray(message[32:96])
    bad[0] ^= 0xFF
    try:
        receiver.receive(pack_fragment(1, seq, 160, 32, bytes(bad)))
    except ValueError:
        print("观察(冲突)：重叠分片字节冲突，整片拒绝，覆盖不变",
              receiver.report(1, seq))

    # 路径缩窄到 46，送回真实报告触发补发；再送一份更旧的报告。
    egress.set_packet_limit(1, 46)
    egress.feedback(1, seq, receiver.report(1, seq))
    egress.feedback(1, seq, (False, ((0, 64), (128, 160))))

    # 补发阶段让第一次本地回调短写，重试应给出相同数据报。
    repair, shorted = [], {}

    def flaky_sink(datagram):
        if "gram" not in shorted:
            shorted["gram"] = datagram
            return 0
        repair.append(datagram)
        return len(datagram)

    while True:
        try:
            result = egress.send_next(flaky_sink)
        except OSError:
            retried = []
            again = egress.send_next(
                lambda d: (retried.append(d), len(d))[1])
            assert retried[0] == shorted["gram"]
            repair.append(retried[0])
            result = again
        if result is None:
            break
    offsets = [decode_fragment(d)[3] for d in repair
               if decode_fragment(d)[0] == 1]
    print("观察(窄路径补发)：46 字节包长下补发偏移", offsets,
          "；短写重试数据报逐字节一致")

    # 补发包到达，接收端首次交付完整消息，且只交付一次。流2 的分包也在
    # 同一 DRR 循环中到达，分别记录各自的交付，避免把已消费的包再投一次。
    delivered = None
    flow2_delivery = None
    for gram in repair:
        outcome = receiver.receive(gram)
        if outcome is None:
            continue
        out_flow, out_seq, _ = outcome
        if out_flow == 1:
            delivered = outcome
        else:
            flow2_delivery = outcome
    assert delivered == (1, seq, message)
    assert receiver.receive(repair[0]) is None
    print("观察(完整交付)：流1 消息逐字节一致，重复旧片不再交付")

    # 完成报告前，另一流已在补发循环中按 DRR 正常交付，同流下一条则被
    # 头阻塞，不得越过未完成的队首。
    if flow2_delivery is not None:
        print("观察(头阻塞)：等待报告期间另一流交付", flow2_delivery)
    egress.feedback(1, seq, receiver.report(1, seq))
    print("观察(完成报告)：发送端释放队首，同流下一条恢复发送资格")


if __name__ == "__main__":
    main()
