import os
import subprocess
import sys
import unittest

from egress import (FRAG_HEADER_SIZE, FRAG_MAX_MESSAGE, FragmentEgress,
                    FragmentReceiver, QueueFull, decode_fragment,
                    pack_fragment)

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MEMORY_CHILD = os.path.join(PROJECT_DIR, "tests", "fragment_memory_child.py")
MSG = bytes((i * 7 + 3) % 256 for i in range(160))
MSG2 = b"next-message-on-flow-one"
SHORT = b"short"


def make_datagram(flow, seq, total, offset, content):
    return pack_fragment(flow, seq, total, offset, content)


class FragmentReceiverValidationTest(unittest.TestCase):
    def test_constructor_validation(self):
        with self.assertRaises(ValueError):
            FragmentReceiver([])
        with self.assertRaises(ValueError):
            FragmentReceiver(range(1, 258))
        with self.assertRaises(ValueError):
            FragmentReceiver([0])
        with self.assertRaises(ValueError):
            FragmentReceiver([65536])
        with self.assertRaises(ValueError):
            FragmentReceiver([True])
        with self.assertRaises(ValueError):
            FragmentReceiver([1], receive_budget=0)
        with self.assertRaises(ValueError):
            FragmentReceiver([1], receive_budget=1048577)
        with self.assertRaises(ValueError):
            FragmentReceiver([1], receive_budget=True)
        FragmentReceiver({1, 2})

    def test_malformed_wire_format(self):
        recv = FragmentReceiver({1})
        with self.assertRaises(ValueError):
            recv.receive(b"short")
        with self.assertRaises(ValueError):
            recv.receive(b"x" * (FRAG_HEADER_SIZE))          # 无内容
        with self.assertRaises(ValueError):
            recv.receive(b"x" * 1233)                        # 超 1232
        with self.assertRaises(ValueError):
            recv.receive("not bytes")
        # bytearray / memoryview 与 bytes 等价；该分片本身就是完整消息
        gram = make_datagram(1, 1, 32, 0, bytes(range(32)))
        self.assertEqual(recv.receive(bytearray(gram)),
                         (1, 1, bytes(range(32))))
        recv2 = FragmentReceiver({1})
        self.assertEqual(recv2.receive(memoryview(gram)),
                         (1, 1, bytes(range(32))))

    def test_unknown_flow_raises_keyerror(self):
        recv = FragmentReceiver({1})
        gram = make_datagram(2, 1, 32, 0, b"x" * 32)
        with self.assertRaises(KeyError):
            recv.receive(gram)
        with self.assertRaises(KeyError):
            recv.report(2, 1)

    def test_header_field_validation(self):
        recv = FragmentReceiver({1})
        base = dict(flow=1, seq=1, total=64, offset=0)
        bad = [
            dict(base, seq=0),
            dict(base, total=0), dict(base, total=262145),
            dict(base, offset=1), dict(base, offset=33),
            dict(base, offset=64),                          # offset >= total
        ]
        for fields in bad:
            with self.assertRaises(ValueError, msg=fields):
                recv.receive(make_datagram(fields["flow"], fields["seq"],
                                           fields["total"], fields["offset"],
                                           b"c" * 32))
        # 声明总长超出 256 KiB：字段可编码但语义非法，按 ValueError 拒绝
        import struct as _struct
        oversized = (_struct.pack("!HIII", 1, 1, FRAG_MAX_MESSAGE + 1, 0)
                     + b"c" * 32)
        with self.assertRaises(ValueError):
            recv.receive(oversized)
        # 内容越过声明总长
        with self.assertRaises(ValueError):
            recv.receive(make_datagram(1, 1, 40, 0, b"c" * 41))
        # 非尾片结束位置未对齐
        with self.assertRaises(ValueError):
            recv.receive(make_datagram(1, 1, 80, 0, b"c" * 33))

    def test_sequence_window_and_delivered_old_fragment(self):
        recv = FragmentReceiver({1})
        gram = make_datagram(1, 1, 32, 0, bytes(range(32)))
        self.assertEqual(recv.receive(gram), (1, 1, bytes(range(32))))
        # 已交付序号的合法旧分片静默忽略
        self.assertIsNone(recv.receive(gram))
        self.assertEqual(recv.report(1, 1), (True, ()))
        with self.assertRaises(ValueError):
            recv.receive(make_datagram(1, 2 + 1, 32, 0, b"x" * 32))
        with self.assertRaises(ValueError):
            recv.report(1, 3)
        # 下一序号正常接收
        self.assertEqual(
            recv.receive(make_datagram(1, 2, 32, 0, b"y" * 32)),
            (1, 2, b"y" * 32))

    def test_conflicting_total_length(self):
        recv = FragmentReceiver({1})
        recv.receive(make_datagram(1, 1, 64, 0, b"a" * 32))
        with self.assertRaises(ValueError):
            recv.receive(make_datagram(1, 1, 80, 32, b"b" * 32))
        self.assertEqual(recv.report(1, 1), (False, ((0, 32),)))


class FragmentReceiverReassemblyTest(unittest.TestCase):
    def test_out_of_order_and_duplicate_only_counted_once(self):
        recv = FragmentReceiver({1})
        message = bytes((i * 5 + 1) % 256 for i in range(96))
        self.assertIsNone(recv.receive(make_datagram(1, 1, 96, 64, message[64:])))
        self.assertIsNone(recv.receive(make_datagram(1, 1, 96, 0, message[:32])))
        self.assertEqual(recv.report(1, 1), (False, ((0, 32), (64, 96))))
        # 同值重复：覆盖不变
        self.assertIsNone(recv.receive(make_datagram(1, 1, 96, 0, message[:32])))
        self.assertEqual(recv.report(1, 1), (False, ((0, 32), (64, 96))))
        # 不同切分方式重到：[32, 96) 与已有 [64,96) 同值重叠并补齐
        delivered = recv.receive(make_datagram(1, 1, 96, 32, message[32:]))
        self.assertEqual(delivered, (1, 1, message))
        self.assertEqual(recv.report(1, 1), (True, ()))

    def test_conflicting_fragment_rejected_whole_without_side_effect(self):
        recv = FragmentReceiver({1})
        message = bytes(range(256))
        recv.receive(make_datagram(1, 1, 256, 0, message[:64]))
        recv.receive(make_datagram(1, 1, 256, 192, message[192:]))
        before = recv.report(1, 1)
        # [32,96) 中只改 [32,64) 内一个已收位置的字节
        bad = bytearray(message[32:96])
        bad[0] ^= 0xFF
        with self.assertRaises(ValueError):
            recv.receive(make_datagram(1, 1, 256, 32, bytes(bad)))
        # 整片拒绝：它带来的新字节 [64,96) 也不能留下
        self.assertEqual(recv.report(1, 1), before)

    def test_budget_rejects_whole_fragment_even_when_it_would_complete(self):
        recv = FragmentReceiver({1, 2}, receive_budget=64)
        message = bytes(range(96))
        recv.receive(make_datagram(1, 1, 96, 0, message[:64]))
        # 会补齐消息但 64+32 > 64：QueueFull 且整片拒绝、不交付
        with self.assertRaises(QueueFull):
            recv.receive(make_datagram(1, 1, 96, 64, message[64:]))
        self.assertEqual(recv.report(1, 1), (False, ((0, 64),)))
        # 另一流的新分片同样被拒，报告仍为空
        with self.assertRaises(QueueFull):
            recv.receive(make_datagram(2, 1, 32, 0, b"z" * 32))
        self.assertEqual(recv.report(2, 1), (False, ()))

    def test_budget_released_after_delivery_then_fragment_accepted(self):
        recv = FragmentReceiver({1, 2}, receive_budget=96)
        message = bytes((i + 9) % 256 for i in range(96))
        recv.receive(make_datagram(1, 1, 96, 0, message[:64]))
        other = make_datagram(2, 1, 64, 0, b"q" * 64)
        with self.assertRaises(QueueFull):
            recv.receive(other)
        # 流1补齐交付，预算释放
        self.assertEqual(recv.receive(
            make_datagram(1, 1, 96, 64, message[64:])), (1, 1, message))
        # 同一分片现在可接受，且它本身就是完整消息、交付一次
        self.assertEqual(recv.receive(other), (2, 1, b"q" * 64))

    def test_report_ranges_are_ordered_and_merged(self):
        recv = FragmentReceiver({1})
        message = bytes(range(128))
        recv.receive(make_datagram(1, 1, 128, 0, message[:32]))
        recv.receive(make_datagram(1, 1, 128, 32, message[32:64]))   # 相接
        recv.receive(make_datagram(1, 1, 128, 96, message[96:]))
        self.assertEqual(recv.report(1, 1), (False, ((0, 64), (96, 128))))
        self.assertEqual(recv.report(1, 1)[1][0], (0, 64))          # tuple 类型


class FragmentEgressValidationTest(unittest.TestCase):
    def test_constructor_validation(self):
        with self.assertRaises(ValueError):
            FragmentEgress({1: 100}, {1: 78, 2: 78})                # 键集合不同
        with self.assertRaises(ValueError):
            FragmentEgress({}, {})
        with self.assertRaises(ValueError):
            FragmentEgress({1: 0}, {1: 78})
        with self.assertRaises(ValueError):
            FragmentEgress({1: 65508}, {1: 78})
        with self.assertRaises(ValueError):
            FragmentEgress({True: 100}, {True: 78})
        with self.assertRaises(ValueError):
            FragmentEgress({1: 100}, {1: 45})
        with self.assertRaises(ValueError):
            FragmentEgress({1: 100}, {1: 1233})
        with self.assertRaises(ValueError):
            FragmentEgress({1: 100}, {1: True})
        FragmentEgress({1: 100, 65535: 1}, {1: 46, 65535: 1232})

    def test_enqueue_validation_and_limits(self):
        eg = FragmentEgress({1: 100}, {1: 1232})
        with self.assertRaises(KeyError):
            eg.enqueue(2, b"x")
        with self.assertRaises(ValueError):
            eg.enqueue(1, b"")
        with self.assertRaises(ValueError):
            eg.enqueue(1, "not bytes")
        with self.assertRaises(ValueError):
            eg.enqueue(1, b"x" * 262145)
        self.assertEqual(eg.enqueue(1, b"a"), 1)
        self.assertEqual(eg.enqueue(1, b"b"), 2)
        eg.enqueue(1, b"c")
        eg.enqueue(1, b"d")
        with self.assertRaises(QueueFull):                       # 每流至多 4 条
            eg.enqueue(1, b"e")
        # 容量拒绝不消耗序号
        self.assertEqual(eg._flows[1].next_seq, 5)

    def test_total_byte_cap(self):
        # 单条消息上限 256 KiB、每流至多 4 条；整实例 8 MiB 上限需要跨流累积。
        flows = set(range(1, 10))
        eg = FragmentEgress({f: 100 for f in flows},
                            {f: 1232 for f in flows})
        chunk = b"x" * 262144
        for flow in range(1, 9):                     # 8 流 × 4 条 × 256 KiB = 8 MiB
            for _ in range(4):
                eg.enqueue(flow, chunk)
        self.assertEqual(eg._total_bytes, 8 * 1024 * 1024)
        # 第 9 流的首条消息（256 KiB）会越过 8 MiB：QueueFull，不消耗序号
        with self.assertRaises(QueueFull):
            eg.enqueue(9, chunk)
        self.assertEqual(len(eg._flows[9].queue), 0)
        self.assertEqual(eg._flows[9].next_seq, 1)

    def test_sequence_exhaustion(self):
        eg = FragmentEgress({1: 100}, {1: 1232})
        eg._flows[1].next_seq = 2 ** 32 - 1
        self.assertEqual(eg.enqueue(1, b"last"), 2 ** 32 - 1)
        with self.assertRaises(OverflowError):
            eg.enqueue(1, b"overflow")
        # OverflowError 不留存消息
        self.assertEqual(len(eg._flows[1].queue), 1)

    def test_set_packet_limit_validation(self):
        eg = FragmentEgress({1: 100}, {1: 78})
        with self.assertRaises(KeyError):
            eg.set_packet_limit(2, 46)
        with self.assertRaises(ValueError):
            eg.set_packet_limit(1, 45)
        with self.assertRaises(ValueError):
            eg.set_packet_limit(1, 1233)
        with self.assertRaises(ValueError):
            eg.set_packet_limit(1, True)
        self.assertIsNone(eg.set_packet_limit(1, 46))


class FragmentFeedbackTest(unittest.TestCase):
    def setUp(self):
        self.eg = FragmentEgress({1: 512}, {1: 78})
        self.eg.enqueue(1, MSG)

    def test_report_shape_validation(self):
        bad_reports = [
            None, [], (False,), (False, (), 1),
            ("no", ()), (1, ()), (False, []), (False, ((0, 32),) * 4097),
            (False, ((0,),)), (False, ((0, 32, 64),)),
            (False, ((True, 32),)), (False, ((0, False),)),
            (False, ((32, 0),)), (False, ((-1, 32),)),
            (False, ((0, 32), (16, 48))),                        # 未排序/重叠
            (False, ((0, 32), (32, 64))),                        # 相接须合并
        ]
        for report in bad_reports:
            with self.assertRaises(ValueError, msg=report):
                self.eg.feedback(1, 1, report)

    def test_report_range_must_fit_message_and_align(self):
        with self.assertRaises(ValueError):
            self.eg.feedback(1, 1, (False, ((0, 160),)))        # 越界
        with self.assertRaises(ValueError):
            self.eg.feedback(1, 1, (False, ((1, 32),)))         # 起点非对齐
        with self.assertRaises(ValueError):
            self.eg.feedback(1, 1, (False, ((0, 33),)))         # 非尾片终点非对齐
        with self.assertRaises(ValueError):
            self.eg.feedback(1, 1, (False, ((0, 64), (64, 160))))  # 已全覆盖却报未完成
        with self.assertRaises(ValueError):
            self.eg.feedback(1, 1, (True, ((0, 32),)))          # 完成报告必须空区间

    def test_unknown_and_unallocated_and_ahead(self):
        with self.assertRaises(KeyError):
            self.eg.feedback(2, 1, (True, ()))
        with self.assertRaises(ValueError):
            self.eg.feedback(1, 2, (False, ()))                 # 尚未进入队首
        with self.assertRaises(ValueError):
            self.eg.feedback(1, 99, (False, ()))                # 从未分配

    def test_late_report_after_completion_is_noop(self):
        self.eg.feedback(1, 1, (True, ()))
        # 队首已移除：迟到的完成/未完成报告都不产生动作、不报错
        self.assertIsNone(self.eg.feedback(1, 1, (True, ())))
        self.assertIsNone(self.eg.feedback(1, 1, (False, ())))
        self.assertEqual(self.eg._total_bytes, 0)

    def test_older_report_cannot_erase_newer_coverage(self):
        # 新报告覆盖 [0,96)
        self.eg.feedback(1, 1, (False, ((0, 96), (128, 160))))
        head = self.eg._flows[1].queue[0]
        self.assertEqual(head.covered, [(0, 96), (128, 160)])
        # 较旧、覆盖更少的报告不能抹去已有覆盖
        self.eg.feedback(1, 1, (False, ((0, 64), (128, 160))))
        self.assertEqual(head.covered, [(0, 96), (128, 160)])
        # 每次未完成报告都把补发游标重置到 0
        self.assertEqual(head.cursor, 0)


class FragmentEgressSchedulingTest(unittest.TestCase):
    def _drain(self, eg, sink):
        out = []
        while True:
            result = eg.send_next(sink)
            if result is None:
                return out
            out.append(result)

    def test_no_packet_when_idle(self):
        eg = FragmentEgress({1: 100}, {1: 78})
        called = []
        self.assertIsNone(eg.send_next(lambda d: called.append(d)))
        self.assertEqual(called, [])
        with self.assertRaises(ValueError):
            eg.send_next("not callable")

    def test_short_write_and_invalid_return_preserve_progress(self):
        eg = FragmentEgress({1: 512}, {1: 78})
        eg.enqueue(1, MSG)
        first = []
        self.assertEqual(eg.send_next(lambda d: (first.append(d), len(d))[1]),
                         (1, 1, 78))
        # 首片成功后游标推进到 64；下一片是 [64,128)，14 头 + 64 内容 = 78
        expected = make_datagram(1, 1, 160, 64, MSG[64:128])
        short = []
        with self.assertRaises(OSError):
            eg.send_next(lambda d: (short.append(d), 0)[1])
        self.assertEqual(short[0], expected)
        # 重试给出完全相同的数据报并正常推进
        retry = []
        self.assertEqual(eg.send_next(lambda d: (retry.append(d), len(d))[1]),
                         (1, 1, 78))
        self.assertEqual(retry[0], expected)
        # 重试成功后游标到 128；下一片是尾片 [128,160)，14 头 + 32 内容 = 46
        tail = make_datagram(1, 1, 160, 128, MSG[128:160])
        # 布尔返回按非法处理，状态不变
        bool_seen = []
        with self.assertRaises(OSError):
            eg.send_next(lambda d: (bool_seen.append(d), True)[1])
        self.assertEqual(bool_seen[0], tail)
        # 回调异常原样传播，状态不变；再试仍是同一片
        with self.assertRaises(RuntimeError):
            eg.send_next(self._raising_sink)
        again = []
        self.assertEqual(eg.send_next(lambda d: (again.append(d), len(d))[1]),
                         (1, 1, 46))
        self.assertEqual(again[0], tail)

    @staticmethod
    def _raising_sink(_datagram):
        raise RuntimeError("sink broken")

    def test_not_reentrant(self):
        eg = FragmentEgress({1: 512}, {1: 78})
        eg.enqueue(1, MSG)

        def reentrant_enqueue(_d):
            eg.enqueue(1, b"x")
        with self.assertRaises(RuntimeError):
            eg.send_next(reentrant_enqueue)

        def reentrant_feedback(_d):
            eg.feedback(1, 1, (True, ()))
        with self.assertRaises(RuntimeError):
            eg.send_next(reentrant_feedback)

        def reentrant_send(_d):
            eg.send_next(len)
        with self.assertRaises(RuntimeError):
            eg.send_next(reentrant_send)

    def test_head_of_line_blocking_and_fifo_continuation(self):
        eg = FragmentEgress({1: 512, 2: 256}, {1: 78, 2: 78})
        eg.enqueue(1, MSG)
        eg.enqueue(1, MSG2)
        eg.enqueue(2, SHORT)
        captured = []
        sink = lambda d: (captured.append(d), len(d))[1]
        # 首轮：流1 发完三个分片后退出，流2 得到服务；流1 第二条不得越过队首
        self._drain(eg, sink)
        flow1 = [decode_fragment(d) for d in captured if decode_fragment(d)[0] == 1]
        self.assertEqual([d[1] for d in flow1], [1, 1, 1])
        # 完成报告到达前，再驱动也没有流1 的新分片
        self.assertIsNone(eg.send_next(sink))
        # 流1 完成报告送达，下一条取得资格
        eg.feedback(1, 1, (True, ()))
        captured.clear()
        self._drain(eg, sink)
        follow = [decode_fragment(d) for d in captured]
        self.assertTrue(follow)
        self.assertTrue(all(d[0] == 1 and d[1] == 2 for d in follow))
        rebuilt = b"".join(d[4] for d in sorted(follow, key=lambda x: x[3]))
        self.assertEqual(rebuilt, MSG2)

    def test_packet_limit_change_keeps_round_and_drr(self):
        eg = FragmentEgress({1: 110, 2: 46}, {1: 78, 2: 78})
        eg.enqueue(1, bytes(128))
        eg.enqueue(2, bytes(32))
        captured = []
        sink = lambda d: (captured.append(d), len(d))[1]
        first = eg.send_next(sink)
        self.assertEqual((first[0], first[2]), (1, 78))
        eg.set_packet_limit(1, 46)
        order = [first]
        while True:
            result = eg.send_next(sink)
            if result is None:
                break
            order.append(result)
        decoded = [decode_fragment(d) for d in captured]
        self.assertEqual([(r[0], d[3], r[2]) for r, d in zip(order, decoded)],
                         [(1, 0, 78), (2, 0, 46), (1, 64, 46), (1, 96, 46)])
        # 流1 后两片都是收紧后的 46 字节（14 头 + 32 内容），按原始负载长度核对
        flow1_grams = [d for d, dec in zip(captured, decoded) if dec[0] == 1]
        self.assertEqual([len(d) for d in flow1_grams], [78, 46, 46])

    def test_drr_matches_baseline_egress_byte_fairness(self):
        # 与基线 Egress 在同量子、同帧长下的逐包顺序一致
        from egress import Egress
        base = Egress({"a": 80, "b": 20}, frame_limit=78)
        for _ in range(4):
            base.enqueue("a", b"x" * 78)
        for _ in range(4):
            base.enqueue("b", b"y" * 78)
        base_order = [base.send_next(len)[0] for _ in range(6)]

        frag = FragmentEgress({1: 80, 2: 20}, {1: 78, 2: 78})
        frag.enqueue(1, bytes(256))       # 4 个 78 字节分片
        frag.enqueue(2, bytes(256))
        frag_order = [frag.send_next(lambda d: len(d))[0] for _ in range(6)]
        self.assertEqual([1 if name == "a" else 2 for name in base_order],
                         frag_order)

    def test_repair_skips_covered_holes_without_crossing_ranges(self):
        eg = FragmentEgress({1: 512}, {1: 1232})
        message = bytes((i * 3) % 256 for i in range(256))
        eg.enqueue(1, message)
        # 中间 [64,128) 已由接收端保留：发送须跳过且不跨越该区间
        eg.feedback(1, 1, (False, ((64, 128),)))
        captured = []
        while eg.send_next(lambda d: (captured.append(d), len(d))[1]) is not None:
            pass
        decoded = [decode_fragment(d) for d in captured]
        self.assertEqual(
            [(d[3], d[3] + len(d[4])) for d in decoded],
            [(0, 64), (128, 256)])
        # 配合被跳过的中间片可在接收端补齐
        recv = FragmentReceiver({1})
        for gram in captured:
            self.assertIsNone(recv.receive(gram))
        self.assertEqual(
            recv.receive(make_datagram(1, 1, 256, 64, message[64:128])),
            (1, 1, message))

    def test_feedback_reactivates_idle_flow_with_zero_credit(self):
        eg = FragmentEgress({1: 512, 2: 256}, {1: 78, 2: 78})
        eg.enqueue(1, bytes(160))
        while eg.send_next(lambda d: len(d)) is not None:
            pass
        self.assertEqual(list(eg._active), [])          # 首轮发完，流1退出
        eg.feedback(1, 1, (False, ((0, 64), (128, 160))))
        self.assertEqual(list(eg._active), [1])
        self.assertEqual(eg._flows[1].credit, 0)        # 零余额重新入队
        # 完成报告移除队首并释放容量
        eg.feedback(1, 1, (True, ()))
        self.assertEqual(list(eg._active), [])
        self.assertEqual(eg._total_bytes, 0)

    def test_next_message_joins_tail_after_completion_report(self):
        # 完成报告移除队首后，下一条以零余额加入活跃队列尾，不抢其他流
        eg = FragmentEgress({1: 100, 2: 100}, {1: 78, 2: 78})
        eg.enqueue(1, bytes(64))                        # 1 片
        eg.enqueue(2, bytes(128))                       # 2 片
        eg.enqueue(1, bytes(64))                        # 流1 第二条
        self.assertEqual(eg.send_next(lambda d: len(d))[0], 1)
        eg.feedback(1, 1, (True, ()))
        order = []
        while True:
            result = eg.send_next(lambda d: len(d))
            if result is None:
                break
            order.append((result[0], result[1]))
        # 流2 已在访问中先得服务，流1 第二条在队尾；随后流2 第二片，再到流1
        self.assertEqual(order, [(2, 1), (1, 2), (2, 1)])


class ScenarioOneIntegrationTest(unittest.TestCase):
    """验收场景 1：160 字节消息的收发联动、冲突/同值两分支与窄路径补发。"""

    def _run_branch(self, conflict):
        recv = FragmentReceiver({1, 2})
        eg = FragmentEgress({1: 512, 2: 256}, {1: 78, 2: 78})
        self.assertEqual((eg.enqueue(1, MSG), eg.enqueue(1, MSG2)), (1, 2))
        self.assertEqual(eg.enqueue(2, SHORT), 1)

        captured = []
        sink = lambda d: (captured.append(d), len(d))[1]
        # 首轮只取流1 的三个分片
        for _ in range(3):
            eg.send_next(sink)
        first_ranges = [(decode_fragment(d)[3],
                         decode_fragment(d)[3] + len(decode_fragment(d)[4]))
                        for d in captured]
        self.assertEqual(first_ranges, [(0, 64), (64, 128), (128, 160)])

        # 尾片、首片按该顺序到达，再重复首片
        self.assertIsNone(recv.receive(captured[2]))
        self.assertIsNone(recv.receive(captured[0]))
        self.assertIsNone(recv.receive(captured[0]))

        # 覆盖 [32,96) 的分片，冲突分支只改一个已收位置的字节
        content = bytearray(MSG[32:96])
        if conflict:
            content[0] ^= 0xFF
        extra = make_datagram(1, 1, 160, 32, bytes(content))
        if conflict:
            with self.assertRaises(ValueError):
                recv.receive(extra)
            self.assertEqual(recv.report(1, 1),
                             (False, ((0, 64), (128, 160))))
        else:
            self.assertIsNone(recv.receive(extra))
            self.assertEqual(recv.report(1, 1),
                             (False, ((0, 96), (128, 160))))

        # 路径缩窄；先保存重叠片到达前的旧报告，再投递实际报告，然后旧报告
        eg.set_packet_limit(1, 46)
        old_report = (False, ((0, 64), (128, 160)))
        actual_report = recv.report(1, 1)
        eg.feedback(1, 1, actual_report)
        eg.feedback(1, 1, old_report)

        # 补发阶段：第一次本地回调短写，重试须给出相同数据报
        shorted = {}
        flow1_repair = []
        flow2_packets = []

        def repair_sink(datagram):
            if "gram" not in shorted:
                shorted["gram"] = datagram
                return 0
            if decode_fragment(datagram)[0] == 2:
                flow2_packets.append(datagram)
            else:
                flow1_repair.append(datagram)
            return len(datagram)

        while True:
            try:
                result = eg.send_next(repair_sink)
            except OSError:
                retried = []
                again = eg.send_next(
                    lambda d: (retried.append(d), len(d))[1])
                self.assertIsNotNone(again)
                self.assertEqual(retried[0], shorted["gram"])
                gram = retried[0]
                if decode_fragment(gram)[0] == 2:
                    flow2_packets.append(gram)
                else:
                    flow1_repair.append(gram)
                result = again
            if result is None:
                break

        offsets = [decode_fragment(d)[3] for d in flow1_repair]
        if conflict:
            self.assertEqual(offsets, [64, 96])
        else:
            self.assertEqual(offsets, [96])
        for gram in flow1_repair:
            self.assertLessEqual(len(gram), 46)

        # 补发包送到接收端，完整消息只交付一次
        delivered = None
        for gram in flow1_repair:
            delivered = recv.receive(gram)
        self.assertEqual(delivered, (1, 1, MSG))
        self.assertIsNone(recv.receive(flow1_repair[0]))   # 不重复交付

        # 完成报告前另一流可交付，同流下一条仍被头阻塞
        self.assertTrue(flow2_packets)
        self.assertEqual(recv.receive(flow2_packets[0]), (2, 1, SHORT))
        self.assertIsNone(eg.send_next(sink))

        # 完成报告送达后同流按 FIFO 继续
        self.assertEqual(recv.report(1, 1), (True, ()))
        eg.feedback(1, 1, (True, ()))
        more = []
        while True:
            result = eg.send_next(lambda d: (more.append(d), len(d))[1])
            if result is None:
                break
        follow = [decode_fragment(d) for d in more]
        self.assertTrue(all(d[0] == 1 and d[1] == 2 for d in follow))
        rebuilt = b"".join(d[4] for d in sorted(follow, key=lambda x: x[3]))
        self.assertEqual(rebuilt, MSG2)

        # 完成后抵达的旧分片与旧报告不能再交付或重启补发
        self.assertIsNone(recv.receive(captured[0]))
        self.assertEqual(recv.report(1, 1), (True, ()))
        eg.feedback(1, 1, (True, ()))
        self.assertIsNone(eg.send_next(sink))

    def test_same_value_branch(self):
        self._run_branch(False)

    def test_conflict_branch(self):
        self._run_branch(True)


class ScenarioTwoSchedulingTest(unittest.TestCase):
    def test_real_udp_byte_charging_across_two_flows(self):
        eg = FragmentEgress({1: 110, 2: 46}, {1: 78, 2: 78})
        m1 = bytes((i * 3 + 1) % 256 for i in range(128))
        m2 = bytes((i * 5 + 7) % 256 for i in range(32))
        eg.enqueue(1, m1)
        eg.enqueue(2, m2)
        captured = []
        sink = lambda d: (captured.append(d), len(d))[1]
        first = eg.send_next(sink)
        eg.set_packet_limit(1, 46)
        order = [first]
        while True:
            result = eg.send_next(sink)
            if result is None:
                break
            order.append(result)
        decoded = [decode_fragment(d) for d in captured]
        self.assertEqual(
            [(r[0], d[3], r[2]) for r, d in zip(order, decoded)],
            [(1, 0, 78), (2, 0, 46), (1, 64, 46), (1, 96, 46)])
        flow1 = [d for d in decoded if d[0] == 1]
        self.assertEqual([d[3] for d in flow1], [0, 64, 96])
        self.assertEqual(b"".join(d[4] for d in sorted(flow1, key=lambda x: x[3])),
                         m1)


class ScenarioThreeMemoryTest(unittest.TestCase):
    def test_tracemalloc_peak_in_new_process(self):
        proc = subprocess.run(
            [sys.executable, "-I", MEMORY_CHILD, PROJECT_DIR],
            capture_output=True, text=True, timeout=60)
        self.assertEqual(proc.returncode, 0,
                         f"child failed\n{proc.stdout}\n{proc.stderr}")
        values = {}
        for line in proc.stdout.splitlines():
            if "=" in line:
                key, value = line.split("=", 1)
                values[key] = value
        peak = int(values["PEAK"])
        unfinished = int(values["UNFINISHED"])
        self.assertLess(peak, 8 * 1024 * 1024)
        self.assertEqual(unfinished, 255)
        self.assertLess(float(values["ELAPSED"]), 10)
        print(f"观察(内存)：净峰值 {peak} 字节 ({peak / 1024 / 1024:.3f} MiB)，"
              f"未完成流 {unfinished} 条，耗时 {values['ELAPSED']} 秒")


if __name__ == "__main__":
    unittest.main()
