import time
import unittest

from egress import Egress, QueueFull


def make_acceptance_egress():
    """场景一/二的统一初态：A 量子 4、B 量子 3，每流限额 8。"""
    eg = Egress({"A": 4, "B": 3}, flow_limit=8, frame_limit=8)
    eg.enqueue("A", b"A1")          # 2 字节
    eg.enqueue("A", b"A22")         # 3 字节
    eg.enqueue("A", b"A33")         # 3 字节
    eg.enqueue("B", b"B11")         # 3 字节
    eg.enqueue("B", b"B22")         # 3 字节
    ticket_a = eg.reserve("A", 4)
    ticket_b = eg.reserve("B", 4)
    return eg, ticket_a, ticket_b


class BatchPrefixTest(unittest.TestCase):
    def test_batch_order_and_k1_vs_k2_tickets(self):
        # ---- 相同初态，k=1 ----
        eg1, ta1, tb1 = make_acceptance_egress()
        seen1 = []
        result1 = eg1.send_batch(lambda batch: (seen1.extend(batch), 1)[1], 4)
        self.assertEqual(seen1, [b"A1", b"B11", b"A22", b"A33"])
        self.assertEqual(result1, [("A", 2)])
        print(f"观察(k=1)：回调实见 {seen1}，返回 {result1}；"
              f"仅 A1 离队，A 票据就绪={eg1.reservation_ready(ta1)}，"
              f"B 票据就绪={eg1.reservation_ready(tb1)}")
        # A 仍占 6 字节（A22+A33），预留 4 无法容纳；B 剩 3 字节（B22），也不够
        self.assertFalse(eg1.reservation_ready(ta1))
        self.assertFalse(eg1.reservation_ready(tb1))
        with self.assertRaises(QueueFull):
            eg1.enqueue_reserved(ta1, b"aaaa")
        with self.assertRaises(QueueFull):
            eg1.enqueue_reserved(tb1, b"bbbb")

        # ---- 相同初态，k=2 ----
        eg2, ta2, tb2 = make_acceptance_egress()
        seen2 = []
        result2 = eg2.send_batch(lambda batch: (seen2.extend(batch), 2)[1], 4)
        self.assertEqual(seen2, [b"A1", b"B11", b"A22", b"A33"])
        self.assertEqual(result2, [("A", 2), ("B", 3)])
        print(f"观察(k=2)：回调实见 {seen2}，返回 {result2}；"
              f"A1/B11 离队，A 票据就绪={eg2.reservation_ready(ta2)}，"
              f"B 票据就绪={eg2.reservation_ready(tb2)}")
        # A 仍占 6（A22+A33），预留 4 不够；B 剩 3（B22），4+3=7<=8，就绪
        self.assertFalse(eg2.reservation_ready(ta2))
        self.assertTrue(eg2.reservation_ready(tb2))
        with self.assertRaises(QueueFull):
            eg2.enqueue_reserved(ta2, b"aaaa")
        # B 普通入队 2 字节：3+4(预留)+2=9>8，必须在兑换前就被拒绝
        with self.assertRaises(QueueFull):
            eg2.enqueue("B", b"xx")
        # 兑换 B：恰好 4 字节，票据失效，真实报文进入 B 的 FIFO 尾部
        eg2.enqueue_reserved(tb2, b"bbbb")
        self.assertEqual(eg2.queued_bytes("B"), 7)
        with self.assertRaises(ValueError):
            eg2.reservation_ready(tb2)
        with self.assertRaises(ValueError):
            eg2.enqueue_reserved(tb2, b"bbbb")
        print(f"观察：B 票据已兑换为真实 4 字节报文，B 排队 {eg2.queued_bytes('B')} 字节，"
              f"票据再次使用报 ValueError")

        # ---- 沿 k=2 的状态继续：旧入口发 A2 后 A 票据才可兑换 ----
        self.assertEqual(eg2.send_next(len), ("A", 3))   # 发出 A22
        # A 剩 A33(3)，3+4=7<=8 -> A 票据自动就绪
        self.assertTrue(eg2.reservation_ready(ta2))
        with self.assertRaises(ValueError):
            eg2.enqueue_reserved(ta2, b"aaa")  # 长度不符，票据不被吞
        self.assertTrue(eg2.reservation_ready(ta2))
        eg2.enqueue_reserved(ta2, b"aaaa")
        print("观察：旧入口发出 A2 后 A 票据自动就绪，等长兑换成功，错长兑换不吞票据")

        # 调度次序按 DRR 轮转：A33、B22，再轮到两张已兑换票据产生的报文；
        # 关键是每条流内部严格 FIFO（B22 先于 bbbb，A33 先于 aaaa）。
        order = []
        while True:
            r = eg2.send_next(len)
            if r is None:
                break
            order.append(r)
        self.assertEqual(order, [("A", 3), ("B", 3), ("A", 4), ("B", 4)])
        self.assertIsNone(eg2.send_next(len))
        print(f"观察：尾部调度次序 {order}，每流严格 FIFO，已确认包未重复发送")

    def test_retry_after_zero_invalid_and_exception(self):
        # 非法返回与抛异常仅在回调未确认任何包（等价 k=0）时允许；
        # 三种失败路径都必须让下一次批量调用看到完全相同的批次顺序。
        for mode in ("zero", "invalid", "raise"):
            eg, ta, tb = make_acceptance_egress()
            before = {f: (list(s.pending), s.queued_bytes, s.credit)
                      for f, s in eg._flows.items()}
            active_before = list(eg._active)

            def callback(batch):
                if mode == "zero":
                    return 0                     # 合法的 k=0
                if mode == "invalid":
                    return True                  # 布尔值不是整数前缀长度
                raise BlockingIOError("sink not ready")

            if mode == "raise":
                with self.assertRaises(BlockingIOError):
                    eg.send_batch(callback, 4)
            elif mode == "invalid":
                with self.assertRaises(OSError):
                    eg.send_batch(callback, 4)
            else:
                self.assertEqual(eg.send_batch(callback, 4), [])
            # 队列、调度、预留均无任何变化
            for f, s in eg._flows.items():
                self.assertEqual((list(s.pending), s.queued_bytes, s.credit), before[f])
            self.assertEqual(list(eg._active), active_before)
            self.assertFalse(eg.reservation_ready(ta))
            self.assertFalse(eg.reservation_ready(tb))

            seen = []
            result = eg.send_batch(lambda b: (seen.extend(b), 1)[1], 4)
            self.assertEqual(seen, [b"A1", b"B11", b"A22", b"A33"])
            self.assertEqual(result, [("A", 2)])
            print(f"观察(重试/{mode})：失败后状态不变，下一批回调仍见同一顺序 {seen}，"
                  f"两张票据仍未就绪")

    def test_empty_queue_does_not_call_back(self):
        eg = Egress({"A": 4})
        calls = []
        self.assertEqual(eg.send_batch(lambda b: calls.append(b) or 1, 4), [])
        self.assertEqual(calls, [])
        print("观察：空队列不调用回调，send_batch 直接返回空列表")

    def test_batch_and_send_next_alternate(self):
        eg = Egress({"a": 4, "b": 4}, flow_limit=20, frame_limit=8)
        for payload in (b"1", b"22", b"333"):
            eg.enqueue("a", payload)
        for payload in (b"x", b"yy"):
            eg.enqueue("b", payload)
        self.assertEqual(eg.send_batch(lambda b: 2, 4), [("a", 1), ("a", 2)])
        self.assertEqual(eg.send_next(len), ("b", 1))
        self.assertEqual(eg.send_batch(lambda b: 1, 4), [("b", 2)])
        rest = []
        while True:
            r = eg.send_next(len)
            if r is None:
                break
            rest.append(r)
        self.assertEqual(rest, [("a", 3)])
        self.assertIsNone(eg.send_next(len))
        print("观察：send_batch 与 send_next 可交替调用，调度状态无缝衔接")

    def test_batch_validation(self):
        eg = Egress({"A": 4})
        eg.enqueue("A", b"x")
        for bad in (0, 65, True, False, 1.0, "4"):
            with self.assertRaises(ValueError):
                eg.send_batch(lambda b: 1, bad)
        with self.assertRaises(OSError):
            eg.send_batch(lambda b: -1, 4)
        with self.assertRaises(OSError):
            eg.send_batch(lambda b: 2, 1)  # k 超出批长
        print("观察：max_packets 仅收 1..64 的整数，非法 k 一律抛 OSError 且不改状态")


class ReservationTest(unittest.TestCase):
    def test_waiting_blocks_normal_enqueue_and_auto_readies(self):
        eg = Egress({"A": 4}, flow_limit=8, frame_limit=8)
        eg.enqueue("A", b"123456")          # 6 字节
        ticket = eg.reserve("A", 4)        # 6+4>8，等待中
        self.assertFalse(eg.reservation_ready(ticket))
        with self.assertRaises(QueueFull):
            eg.enqueue("A", b"x")          # 等待期间普通入队一律拒绝
        self.assertEqual(eg.queued_bytes("A"), 6)  # 预留不计入排队字节
        # 重复申请报 QueueFull
        with self.assertRaises(QueueFull):
            eg.reserve("A", 1)
        eg.send_next(len)                  # 发出 6 字节，腾出真实空位
        self.assertTrue(eg.reservation_ready(ticket))
        # 就绪后普通入队只能用扣除预留之后的剩余容量：8-4=4 字节
        eg.enqueue("A", b"abc")           # 3 <= 4，成功
        eg.enqueue("A", b"d")             # 再 1 字节，剩余 4 用满
        with self.assertRaises(QueueFull):
            eg.enqueue("A", b"e")         # 预留的 4 字节不被普通入队抢占
        # 兑换恰好等长报文：3+1+4=8，票据失效后报文进入 FIFO
        eg.enqueue_reserved(ticket, b"abcd")
        self.assertEqual(eg.queued_bytes("A"), 8)
        print("观察：预留等待时普通入队全拒；空位释放后自动就绪且顶住普通入队；"
              "queued_bytes 始终只统计真实报文")

    def test_cancel_waiting_and_ready(self):
        # 等待中取消
        eg = Egress({"A": 4}, flow_limit=8, frame_limit=8)
        eg.enqueue("A", b"123456")
        waiting = eg.reserve("A", 4)
        self.assertFalse(eg.reservation_ready(waiting))
        eg.cancel_reservation(waiting)
        with self.assertRaises(ValueError):
            eg.reservation_ready(waiting)
        eg.enqueue("A", b"xy")             # 取消后容量恢复，可入 2 字节
        # 就绪后取消
        ready = eg.reserve("A", 4)         # 8 字节排队，仍等待
        eg.send_next(len)                  # 发 6，剩 2 -> 就绪
        self.assertTrue(eg.reservation_ready(ready))
        eg.cancel_reservation(ready)
        with self.assertRaises(ValueError):
            eg.cancel_reservation(ready)
        self.assertEqual(eg.queued_bytes("A"), 2)  # 既有报文不受影响
        print("观察：等待中与就绪后的取消都只解除预留，既有报文原样保留")

    def test_failed_redemption_keeps_ticket(self):
        eg = Egress({"A": 4}, flow_limit=8, frame_limit=8)
        eg.enqueue("A", b"12345678")
        ticket = eg.reserve("A", 4)
        # 未就绪兑换：QueueFull，票据保留
        with self.assertRaises(QueueFull):
            eg.enqueue_reserved(ticket, b"abcd")
        self.assertFalse(ticket.finished)
        self.assertFalse(eg.reservation_ready(ticket))
        eg.send_next(len)  # 清空 -> 自动就绪
        self.assertTrue(eg.reservation_ready(ticket))
        # 长度不符 / 非 bytes：ValueError，票据仍在且仍就绪
        with self.assertRaises(ValueError):
            eg.enqueue_reserved(ticket, b"abc")
        with self.assertRaises(ValueError):
            eg.enqueue_reserved(ticket, 1234)
        self.assertTrue(eg.reservation_ready(ticket))
        # 票据仍可正常兑换
        eg.enqueue_reserved(ticket, b"abcd")
        self.assertEqual(eg.queued_bytes("A"), 4)
        with self.assertRaises(ValueError):
            eg.cancel_reservation(ticket)
        print("观察：未就绪/错长/非字节的兑换都不吞票据，成功兑换后票据才失效")

    def test_ticket_validation_and_independent_flows(self):
        eg = Egress({"A": 4, "B": 4}, flow_limit=8, frame_limit=8)
        other = Egress({"A": 4}, flow_limit=8, frame_limit=8)
        ta = eg.reserve("A", 4)
        tb = eg.reserve("B", 4)            # 不同流各自独立，不冲突
        self.assertTrue(eg.reservation_ready(ta))
        self.assertTrue(eg.reservation_ready(tb))
        with self.assertRaises(ValueError):
            eg.reservation_ready(object())
        with self.assertRaises(ValueError):
            eg.reservation_ready(other.reserve("A", 1))  # 其他 Egress 的票据
        with self.assertRaises(ValueError):
            eg.enqueue_reserved(ta, "abcd")              # 非 bytes
        with self.assertRaises(ValueError):
            eg.reserve("A", 0)
        with self.assertRaises(ValueError):
            eg.reserve("A", True)
        with self.assertRaises(KeyError):
            eg.reserve("C", 1)
        with self.assertRaises(KeyError):
            eg.queued_bytes("C")
        # 拒绝均无副作用：票据仍可正常兑换
        eg.enqueue_reserved(ta, b"abcd")
        eg.enqueue_reserved(tb, b"4321")
        self.assertEqual(eg.queued_bytes("A"), 4)
        self.assertEqual(eg.queued_bytes("B"), 4)
        print("观察：非法/外来/已结束票据及非法大小均报 ValueError 且无副作用，未知流报 KeyError")


class LargeFanoutPerformanceTest(unittest.TestCase):
    def test_4096_flows_batch_completes_without_idle_spin(self):
        nflows = 4096
        eg = Egress({i: 1 for i in range(nflows)})
        payload = b"z" * 65507
        for i in range(nflows):
            eg.enqueue(i, payload)
        seen = []
        start = time.perf_counter()
        result = eg.send_batch(lambda b: (seen.extend(b), 1)[1], 64)
        elapsed = time.perf_counter() - start
        self.assertLess(elapsed, 5.0)
        self.assertEqual(result, [(0, 65507)])           # 确认首个入队流
        self.assertEqual(len(seen), 64)                 # 回调拿到完整 64 包批次
        self.assertEqual(seen[0], payload)
        # 旧入口必须选出第二个入队流（干等快路后调度次序不被破坏）
        self.assertEqual(eg.send_next(len), (1, 65507))
        print(f"观察：{nflows} 个活跃流、每流一条 65507 字节报文，"
              f"批量调用耗时 {elapsed * 1000:.1f} ms，确认流 0，旧入口接着选流 1")


if __name__ == "__main__":
    unittest.main(verbosity=2)
