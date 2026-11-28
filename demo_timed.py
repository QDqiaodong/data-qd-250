"""TimedEgress 最小事件循环示例：三种典型情况的处理。

只模拟本地出口占用：send 回调返回帧长表示本地接收，不代表远端收到。
用注入的 tick 驱动，时刻不推进逐字节循环，所有判断都是整数推导。
"""

from egress import (DeadlineInfeasible, DeadlineOverrun, QueueFull,
                   TimedEgress)


def main():
    t = 10 ** 12
    eg = TimedEgress({"P": 2, "S": 1, "A": 1, "B": 1})
    eg.enqueue("P", b"ppp")
    eg.enqueue("S", b"ss")
    eg.enqueue_due("A", b"a1", t + 12, now=t)
    eg.enqueue_due("A", b"a2", t + 7, now=t)
    eg.enqueue_due("B", b"bbb", t + 10, now=t)

    # 情况一：接收阶段就发现整组承诺无法兑现——提交当场拒绝，状态不变。
    try:
        eg.enqueue_due("A", b"late", t + 1, now=t)
    except DeadlineInfeasible:
        print("情况一：新控制帧会破坏已接收承诺，enqueue_due 抛 DeadlineInfeasible，队列不变")

    # 情况二：出口暂时不可写——失败不离队、不占用出口，同一时刻重试。
    blocked = {"on": True}

    def send(payload):
        if blocked["on"]:
            raise BlockingIOError("本地出口暂不可写")
        return len(payload)

    now = t
    while True:
        try:
            result = eg.run_one(now, send)
        except BlockingIOError:
            print("情况二：回调抛 BlockingIOError，状态不变；同一时刻再试一次")
            blocked["on"] = False
            continue
        if result is None:
            break
        lane, flow, size, finish = result
        print(f"本地接收 lane={lane} flow={flow} {size} 字节，占用至 tick {finish - t}（相对 t）")
        now = finish  # 事件循环在上一条预计完成时刻再唤醒

    # 情况三：事件循环叫晚了——整组承诺已不可行，run_one 抛 DeadlineOverrun，
    # 不偷偷丢控制帧；调用方显式撤下某条流的未发控制帧后再继续。
    late = TimedEgress({"A": 1, "B": 1, "P": 2})
    late.enqueue_due("A", b"aa", t + 2, now=t)
    late.enqueue_due("B", b"bbb", t + 10, now=t)
    late.enqueue("P", b"ppp")
    try:
        late.run_one(t + 4, len)
    except DeadlineOverrun:
        print("情况三：叫晚到 t+4，DeadlineOverrun；撤下 A 未发的控制帧后恢复调度")
        removed = late.cancel_due("A")
        print(f"撤下条数={removed}，剩余承诺只按 B 调度")
    print("恢复后首包：", late.run_one(t + 4, len))


if __name__ == "__main__":
    main()
