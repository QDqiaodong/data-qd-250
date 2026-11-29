import os
import subprocess
import sys
import unittest

from egress import (FragmentEgress, PublishFull, QueueFull, TelemetryGateway,
                    decode_fragment, pack_fragment)

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MEMORY_CHILD = os.path.join(PROJECT_DIR, "tests", "gateway_memory_child.py")


def _msg(tag, size):
    return bytes(((tag * 37 + index) % 256) for index in range(size))


def _feed(gateway, flow, seq, message, chunk=1152):
    """用 1152 字节以内的独立小片把一条消息送达网关；返回末片的结果。"""
    total = len(message)
    offset = 0
    last = None
    while offset < total:
        end = min(offset + chunk, total)
        if end != total:
            end -= end % 32
        last = gateway.receive(pack_fragment(flow, seq, total, offset,
                                             message[offset:end]))
        offset = end
    return last


class TelemetryGatewayValidationTest(unittest.TestCase):
    def test_constructor_validation(self):
        bad = [
            dict(delivery_budget=0), dict(delivery_budget=4194305),
            dict(delivery_budget=True), dict(delivery_budget=1.0),
            dict(delivery_slots=0), dict(delivery_slots=4097),
            dict(delivery_slots=False),
            dict(replay_limit=-1), dict(replay_limit=129),
            dict(replay_limit=False),
            dict(receive_budget=0), dict(receive_budget=1048577),
            dict(receive_budget=True),
        ]
        for kwargs in bad:
            with self.assertRaises(ValueError, msg=kwargs):
                TelemetryGateway({1}, **kwargs)
        with self.assertRaises(ValueError):
            TelemetryGateway({})
        with self.assertRaises(ValueError):
            TelemetryGateway({True})
        with self.assertRaises(ValueError):
            TelemetryGateway(range(1, 258))
        # 边界值合法
        TelemetryGateway({1}, delivery_budget=1, delivery_slots=1,
                         replay_limit=0, receive_budget=1)
        TelemetryGateway({65535}, delivery_budget=4194304,
                         delivery_slots=4096, replay_limit=128)

    def test_receive_errors_follow_fragment_receiver(self):
        gateway = TelemetryGateway({1, 2})
        with self.assertRaises(KeyError):
            gateway.receive(pack_fragment(3, 1, 32, 0, b"x" * 32))
        with self.assertRaises(ValueError):
            gateway.receive(pack_fragment(1, 0, 32, 0, b"x" * 32))
        with self.assertRaises(ValueError):
            gateway.receive(pack_fragment(1, 2, 32, 0, b"x" * 32))   # 超前序号
        gateway.receive(pack_fragment(1, 1, 64, 0, b"a" * 32))
        with self.assertRaises(ValueError):
            gateway.receive(pack_fragment(1, 1, 64, 0, b"b" * 32))   # 重叠冲突整片
        self.assertEqual(gateway.report(1, 1), (False, ((0, 32),)))
        with self.assertRaises(KeyError):
            gateway.report(9, 1)

    def test_receive_budget_checked_before_delivery_budget(self):
        gateway = TelemetryGateway({1}, receive_budget=64,
                                   delivery_budget=1024, delivery_slots=10,
                                   replay_limit=5)
        gateway.receive(pack_fragment(1, 1, 96, 0, b"x" * 32))
        gateway.receive(pack_fragment(1, 1, 96, 32, b"x" * 32))
        # 本会补齐消息，但接收预算 64 已满：必须是 QueueFull 而非 PublishFull
        with self.assertRaises(QueueFull) as caught:
            gateway.receive(pack_fragment(1, 1, 96, 64, b"x" * 32))
        self.assertNotIsInstance(caught.exception, PublishFull)
        self.assertEqual(gateway.report(1, 1), (False, ((0, 64),)))

    def test_legal_old_fragment_returns_none(self):
        gateway = TelemetryGateway({1})
        first = pack_fragment(1, 1, 32, 0, b"x" * 32)
        self.assertEqual(gateway.receive(first), (1, 1, 1))
        self.assertIsNone(gateway.receive(first))
        self.assertEqual(gateway.report(1, 1), (True, ()))


class TelemetryGatewayPublishTest(unittest.TestCase):
    def test_publication_ids_are_monotonic(self):
        gateway = TelemetryGateway({1, 2}, replay_limit=4)
        self.assertEqual(gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32)),
                         (1, 1, 1))
        self.assertEqual(gateway.receive(pack_fragment(2, 1, 32, 0, b"b" * 32)),
                         (2, 2, 1))
        self.assertEqual(gateway.receive(pack_fragment(1, 2, 32, 0, b"c" * 32)),
                         (3, 1, 2))

    def test_no_match_and_no_replay_completes_without_retaining(self):
        gateway = TelemetryGateway({1, 2}, delivery_budget=32,
                                   delivery_slots=1, replay_limit=0)
        # 容量极小，但没有订阅、窗口关闭：无需保留正文，逐条完成并推进序号。
        self.assertEqual(gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32)),
                         (1, 1, 1))
        self.assertEqual(gateway.receive(pack_fragment(1, 2, 32, 0, b"b" * 32)),
                         (2, 1, 2))
        self.assertEqual(gateway.buffered_bytes(), 0)
        self.assertEqual(gateway.report(1, 1), (True, ()))

    def test_same_content_different_publication_charged_separately(self):
        gateway = TelemetryGateway({1}, delivery_budget=64, delivery_slots=4,
                                   replay_limit=0)
        handle = gateway.subscribe({1})
        body = b"same" * 8
        self.assertEqual(gateway.receive(pack_fragment(1, 1, 32, 0, body)),
                         (1, 1, 1))
        self.assertEqual(gateway.receive(pack_fragment(1, 2, 32, 0, body)),
                         (2, 1, 2))
        self.assertEqual(gateway.buffered_bytes(), 64)
        gateway.ack(handle, 1)
        self.assertEqual(gateway.buffered_bytes(), 32)

    def test_multiple_holders_and_window_count_once(self):
        gateway = TelemetryGateway({1}, delivery_budget=64, delivery_slots=4,
                                   replay_limit=4)
        gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32))
        gateway.subscribe({1})          # 引用窗口历史，不额外计费
        gateway.subscribe({1}, replay=4)
        self.assertEqual(gateway.buffered_bytes(), 32)

    def test_failed_publish_keeps_arithmetic_exact_and_retryable(self):
        gateway = TelemetryGateway({1}, delivery_budget=64, delivery_slots=1,
                                   replay_limit=0)
        handle = gateway.subscribe({1})
        gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32))
        before = gateway.report(1, 2)
        with self.assertRaises(PublishFull):
            gateway.receive(pack_fragment(1, 2, 32, 0, b"b" * 32))
        # 报告、容量、编号推进都停留在调用前
        self.assertEqual(gateway.report(1, 2), before)
        self.assertEqual(gateway.buffered_bytes(), 32)
        self.assertEqual(gateway.peek(handle)[0], 1)
        gateway.ack(handle, 1)
        # 原样重试同一末片成功
        self.assertEqual(gateway.receive(pack_fragment(1, 2, 32, 0, b"b" * 32)),
                         (2, 1, 2))
        self.assertEqual(gateway.buffered_bytes(), 32)

    def test_failed_publish_preserves_other_flows_assembly(self):
        gateway = TelemetryGateway({1, 2}, delivery_budget=64, delivery_slots=1,
                                   replay_limit=0)
        handle = gateway.subscribe({1, 2})
        gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32))    # 占满 1 条
        # 流 2 组装一半
        gateway.receive(pack_fragment(2, 1, 64, 0, b"q" * 32))
        with self.assertRaises(PublishFull):
            gateway.receive(pack_fragment(2, 1, 64, 32, b"q" * 32))
        # 流 2 的组装进度仍在，其它流不受影响
        self.assertEqual(gateway.report(2, 1), (False, ((0, 32),)))
        self.assertEqual(gateway.report(1, 1), (True, ()))
        gateway.ack(handle, 1)
        self.assertEqual(gateway.receive(pack_fragment(2, 1, 64, 32, b"q" * 32)),
                         (2, 2, 1))

    def test_slot_and_byte_limits(self):
        gateway = TelemetryGateway({1}, delivery_budget=64, delivery_slots=2,
                                   replay_limit=0)
        handle = gateway.subscribe({1})
        gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32))
        gateway.receive(pack_fragment(1, 2, 32, 0, b"b" * 32))
        with self.assertRaises(PublishFull):
            gateway.receive(pack_fragment(1, 3, 32, 0, b"c" * 32))   # 3 > 2 条
        gateway.ack(handle, 1)
        self.assertEqual(gateway.receive(pack_fragment(1, 3, 32, 0, b"c" * 32)),
                         (3, 1, 3))
        # 字节上限：再放一条 32 字节会超过 64
        with self.assertRaises(PublishFull):
            gateway.receive(pack_fragment(1, 4, 32, 0, b"d" * 32))


class TelemetryGatewaySubscribeTest(unittest.TestCase):
    def test_subscribe_validation_and_handles(self):
        gateway = TelemetryGateway({1, 2}, replay_limit=4)
        with self.assertRaises(ValueError):
            gateway.subscribe(set())
        with self.assertRaises(ValueError):
            gateway.subscribe(range(1, 258))
        with self.assertRaises(KeyError):
            gateway.subscribe({3})
        with self.assertRaises(ValueError):
            gateway.subscribe({1}, replay=129)
        with self.assertRaises(ValueError):
            gateway.subscribe({1}, replay=False)
        with self.assertRaises(ValueError):
            gateway.subscribe({True})
        handle = gateway.subscribe({1})
        self.assertIs(type(handle), int)
        gateway.unsubscribe(handle)
        # 句柄不复用
        self.assertNotEqual(gateway.subscribe({1}), handle)

    def test_subscription_cap(self):
        gateway = TelemetryGateway({1}, replay_limit=1)
        handles = [gateway.subscribe({1}) for _ in range(64)]
        with self.assertRaises(QueueFull):
            gateway.subscribe({1})
        gateway.unsubscribe(handles[0])
        self.assertNotEqual(gateway.subscribe({1}), handles[0])

    def test_handle_overflow(self):
        gateway = TelemetryGateway({1}, replay_limit=1)
        gateway._next_handle = 2 ** 63 - 1
        self.assertEqual(gateway.subscribe({1}), 2 ** 63 - 1)
        with self.assertRaises(OverflowError):
            gateway.subscribe({1})

    def test_replay_zero_skips_history(self):
        gateway = TelemetryGateway({1}, replay_limit=4)
        gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32))
        handle = gateway.subscribe({1}, replay=0)
        self.assertIsNone(gateway.peek(handle))
        gateway.receive(pack_fragment(1, 2, 32, 0, b"b" * 32))
        self.assertEqual(gateway.peek(handle)[0], 2)

    def test_replay_takes_latest_matching(self):
        gateway = TelemetryGateway({1, 2}, replay_limit=4)
        gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32))   # 发布 1
        gateway.receive(pack_fragment(2, 1, 32, 0, b"b" * 32))   # 发布 2
        gateway.receive(pack_fragment(1, 2, 32, 0, b"c" * 32))   # 发布 3
        gateway.receive(pack_fragment(2, 2, 32, 0, b"d" * 32))   # 发布 4
        # 流 1 的匹配发布是 1、3；取最近 1 条即发布 3
        handle = gateway.subscribe({1}, replay=1)
        self.assertEqual(gateway.peek(handle)[0], 3)
        handle_all = gateway.subscribe({1, 2}, replay=3)
        ids = []
        while True:
            item = gateway.peek(handle_all)
            if item is None:
                break
            ids.append(item[0])
            gateway.ack(handle_all, item[0])
        self.assertEqual(ids, [2, 3, 4])

    def test_peek_ack_unsubscribe_errors(self):
        gateway = TelemetryGateway({1}, replay_limit=4)
        handle = gateway.subscribe({1})
        self.assertIsNone(gateway.peek(handle))
        with self.assertRaises(ValueError):
            gateway.ack(handle, 1)                 # 空订阅
        gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32))
        gateway.receive(pack_fragment(1, 2, 32, 0, b"b" * 32))
        with self.assertRaises(ValueError):
            gateway.ack(handle, 2)                 # 越过队首
        self.assertEqual(gateway.ack(handle, 1), None)
        self.assertEqual(gateway.peek(handle)[0], 2)
        with self.assertRaises(ValueError):
            gateway.ack(handle, 1)                 # 重复确认
        with self.assertRaises(KeyError):
            gateway.peek(999)
        with self.assertRaises(KeyError):
            gateway.ack(999, 1)
        with self.assertRaises(KeyError):
            gateway.unsubscribe(999)
        with self.assertRaises(ValueError):
            gateway.peek(True)
        with self.assertRaises(ValueError):
            gateway.ack(True, 1)
        with self.assertRaises(ValueError):
            gateway.ack(handle, True)
        gateway.unsubscribe(handle)
        with self.assertRaises(KeyError):
            gateway.peek(handle)


class TelemetryGatewayReplayWindowTest(unittest.TestCase):
    def _publish(self, gateway, flow, seq, tag):
        return gateway.receive(pack_fragment(flow, seq, 32, 0, bytes([tag]) * 32))

    def test_window_keeps_longest_suffix_within_limits(self):
        gateway = TelemetryGateway({1}, delivery_budget=256, delivery_slots=8,
                                   replay_limit=3)
        for index in range(1, 6):
            self._publish(gateway, 1, index, index)
        # 窗口只留最近 3 条：发布 3、4、5
        handle = gateway.subscribe({1}, replay=8)
        ids = []
        while True:
            item = gateway.peek(handle)
            if item is None:
                break
            ids.append(item[0])
            gateway.ack(handle, item[0])
        self.assertEqual(ids, [3, 4, 5])

    def test_window_suffix_cannot_skip_an_older_blocked_record(self):
        # 预算仅容 3 条 32 字节；窗口 3 条。第 4 条发布时窗口将挤掉发布 1。
        gateway = TelemetryGateway({1}, delivery_budget=96, delivery_slots=3,
                                   replay_limit=3)
        for index in range(1, 5):
            self._publish(gateway, 1, index, index)
        handle = gateway.subscribe({1}, replay=3)
        ids = []
        while True:
            item = gateway.peek(handle)
            if item is None:
                break
            ids.append(item[0])
            gateway.ack(handle, item[0])
        self.assertEqual(ids, [2, 3, 4])

    def test_ack_does_not_shrink_window_until_next_publish(self):
        gateway = TelemetryGateway({1}, replay_limit=3)
        for index in range(1, 4):
            self._publish(gateway, 1, index, index)
        handle = gateway.subscribe({1}, replay=3)
        gateway.ack(handle, 1)          # 确认不缩短窗口
        late = gateway.subscribe({1}, replay=3)
        self.assertEqual(gateway.peek(late)[0], 1)
        # 下一次发布才推进窗口；发布 1 已不在义务中，但仍可因窗口保留
        self._publish(gateway, 1, 4, 4)   # 需要 4 条，但上限 3 -> 留 2、3、4
        late2 = gateway.subscribe({1}, replay=3)
        ids = []
        while True:
            item = gateway.peek(late2)
            if item is None:
                break
            ids.append(item[0])
            gateway.ack(late2, item[0])
        self.assertEqual(ids, [2, 3, 4])

    def test_elderly_record_leaves_window_and_cannot_return(self):
        gateway = TelemetryGateway({1}, delivery_budget=64, delivery_slots=4,
                                   replay_limit=2)
        self._publish(gateway, 1, 1, 1)
        self._publish(gateway, 1, 2, 2)
        self._publish(gateway, 1, 3, 3)
        # 窗口 [2,3]；发布 1 已退出窗口且无义务 -> 释放
        self.assertEqual(gateway.buffered_bytes(), 64)
        handle = gateway.subscribe({1}, replay=2)
        ids = []
        while True:
            item = gateway.peek(handle)
            if item is None:
                break
            ids.append(item[0])
            gateway.ack(handle, item[0])
        self.assertEqual(ids, [2, 3])
        # 确认后仍未复活发布 1
        late = gateway.subscribe({1}, replay=2)
        self.assertEqual(gateway.peek(late)[0], 2)

    def test_replay_zero_window_always_empty(self):
        gateway = TelemetryGateway({1}, delivery_budget=64, delivery_slots=4,
                                   replay_limit=0)
        self._publish(gateway, 1, 1, 1)
        self._publish(gateway, 1, 2, 2)
        self.assertEqual(gateway.buffered_bytes(), 0)   # 无订阅、无窗口
        handle = gateway.subscribe({1}, replay=8)
        self.assertIsNone(gateway.peek(handle))


class ScenarioOneIntegrationTest(unittest.TestCase):
    """验收场景 1：replay=0 与 replay=2 两分支的发布背压与发送端等待。"""

    def _drive_sender(self, egress):
        sent = []
        while True:
            result = egress.send_next(lambda d: (sent.append(d), len(d))[1])
            if result is None:
                return sent

    def _run_branch(self, replay):
        gateway = TelemetryGateway({1, 2, 3}, delivery_budget=96,
                                   delivery_slots=3, replay_limit=3)
        messages = {
            (1, 1): bytes(range(32)),
            (2, 1): bytes(range(32, 64)),
            (1, 2): bytes(range(64, 96)),
        }
        published = []
        for key in ((1, 1), (2, 1), (1, 2)):
            published.append(gateway.receive(
                pack_fragment(key[0], key[1], 32, 0, messages[key])))
        self.assertEqual(published, [(1, 1, 1), (2, 2, 1), (3, 1, 2)])
        live3 = gateway.subscribe({3})
        flow1 = gateway.subscribe({1}, replay=replay)
        self.assertEqual(gateway.buffered_bytes(), 96)

        # 发送端以路径上限 46 发送流 3 的 64 字节消息，外加一条排队消息。
        big = _msg(5, 64)
        egress = FragmentEgress({3: 512}, {3: 46})
        seq = egress.enqueue(3, big)
        queued_seq = egress.enqueue(3, b"next-queued-on-flow-three")
        first_round = self._drive_sender(egress)
        self.assertEqual(
            [decode_fragment(d)[3] for d in first_round], [0, 32])
        gateway.receive(first_round[0])
        self.assertEqual(gateway.buffered_bytes(), 96)

        last_fragment = first_round[1]
        flow1_before = gateway.peek(flow1)
        if replay == 0:
            self.assertEqual(gateway.receive(last_fragment), (4, 3, 1))
            self.assertEqual(gateway.buffered_bytes(), 96)
        else:
            with self.assertRaises(PublishFull):
                gateway.receive(last_fragment)
            self.assertEqual(gateway.report(3, seq), (False, ((0, 32),)))
            self.assertEqual(gateway.peek(flow1), flow1_before)
            # 实际报告交回发送端：只补发 [32,64)，下一条仍发不出
            egress.feedback(3, seq, gateway.report(3, seq))
            resend = self._drive_sender(egress)
            self.assertEqual(
                [(decode_fragment(d)[3], decode_fragment(d)[3]
                  + len(decode_fragment(d)[4])) for d in resend], [(32, 64)])
            self.assertIsNone(egress.send_next(lambda d: len(d)))
            # 流 1 订阅确认发布 1，腾出容量后重试同一末片
            gateway.ack(flow1, 1)
            self.assertEqual(gateway.receive(last_fragment), (4, 3, 1))
            self.assertEqual(gateway.buffered_bytes(), 96)
            self.assertEqual(gateway.receive(last_fragment), None)   # 旧末片不重发

        # 流 3 订阅读到发布 4 的完整正文
        item = gateway.peek(live3)
        self.assertEqual((item[0], item[1], item[2]), (4, 3, 1))
        self.assertEqual(item[3], big)

        # 完成报告送达发送端才放行下一序号
        egress.feedback(3, seq, gateway.report(3, seq))
        second_round = self._drive_sender(egress)
        self.assertTrue(second_round)
        rebuilt = b"".join(d[4] for d in sorted(
            (decode_fragment(g) for g in second_round), key=lambda x: x[3]))
        self.assertEqual(rebuilt, b"next-queued-on-flow-three")
        self.assertTrue(all(decode_fragment(g)[1] == queued_seq
                            for g in second_round))

    def test_replay_zero_branch(self):
        self._run_branch(0)

    def test_replay_two_branch(self):
        self._run_branch(2)


class ScenarioTwoIntegrationTest(unittest.TestCase):
    """验收场景 2：回放后缀收缩、跨订阅独立确认与注销释放。"""

    def test_replay_suffix_and_independent_acks(self):
        gateway = TelemetryGateway({1, 2, 3}, delivery_budget=96,
                                   delivery_slots=3, replay_limit=3)
        for flow, seq, tag in ((1, 1, 0), (2, 1, 32), (1, 2, 64)):
            gateway.receive(pack_fragment(flow, seq, 32, 0, bytes(range(tag, tag + 32))))
        live3 = gateway.subscribe({3})
        flow1 = gateway.subscribe({1}, replay=2)
        gateway.ack(flow1, 1)
        big = _msg(5, 64)
        gateway.receive(pack_fragment(3, 1, 64, 0, big[:32]))
        self.assertEqual(gateway.receive(pack_fragment(3, 1, 64, 32, big[32:])),
                         (4, 3, 1))

        all_handle = gateway.subscribe({1, 2, 3}, replay=3)
        self.assertEqual(gateway.peek(all_handle)[0], 3)
        gateway.ack(all_handle, 3)
        self.assertEqual(gateway.peek(all_handle)[0], 4)
        gateway.ack(all_handle, 4)
        self.assertIsNone(gateway.peek(all_handle))
        gateway.unsubscribe(all_handle)
        gateway.ack(live3, 4)
        # 流 1 订阅仍持有发布 3
        self.assertEqual(gateway.peek(flow1)[0], 3)

        self.assertEqual(gateway.receive(pack_fragment(2, 2, 32, 0,
                                                       bytes(range(128, 160)))),
                         (5, 2, 2))
        # 窗口只能留发布 5，交付侧计 64 字节
        self.assertEqual(gateway.buffered_bytes(), 64)
        self.assertEqual(gateway.peek(flow1)[0], 3)            # 老订阅仍可读
        late = gateway.subscribe({1, 2, 3}, replay=3)
        self.assertEqual(gateway.peek(late)[0], 5)             # 新订阅只见发布 5

        gateway.ack(flow1, 3)
        self.assertEqual(gateway.buffered_bytes(), 32)
        late2 = gateway.subscribe({1, 2, 3}, replay=3)
        self.assertEqual(gateway.peek(late2)[0], 5)            # 旧消息不复活

    def test_cross_subscription_ack_and_error_paths(self):
        gateway = TelemetryGateway({1}, replay_limit=4)
        first = gateway.subscribe({1})
        second = gateway.subscribe({1})
        gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32))
        gateway.receive(pack_fragment(1, 2, 32, 0, b"b" * 32))
        # 第一个订阅确认发布 1 不影响第二个订阅的资格
        gateway.ack(first, 1)
        self.assertEqual(gateway.peek(second)[0], 1)
        with self.assertRaises(ValueError):
            gateway.ack(second, 2)                    # 越过队首
        self.assertEqual(gateway.ack(second, 1), None)
        with self.assertRaises(ValueError):
            gateway.ack(second, 1)                    # 重复确认
        with self.assertRaises(KeyError):
            gateway.peek(4242)
        with self.assertRaises(ValueError):
            gateway.subscribe({1}, replay=-1)

    def test_unsubscribe_releases_last_obligation_outside_window(self):
        gateway = TelemetryGateway({1}, delivery_budget=64, delivery_slots=2,
                                   replay_limit=0)
        handle = gateway.subscribe({1})
        gateway.receive(pack_fragment(1, 1, 32, 0, b"a" * 32))
        gateway.receive(pack_fragment(1, 2, 32, 0, b"b" * 32))
        self.assertEqual(gateway.buffered_bytes(), 64)
        gateway.unsubscribe(handle)                   # 释放回放窗口之外的全部义务
        self.assertEqual(gateway.buffered_bytes(), 0)
        with self.assertRaises(KeyError):
            gateway.peek(handle)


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
        late = int(values["LATE"])
        self.assertLess(peak, 10 * 1024 * 1024)
        self.assertEqual(late, 32)
        self.assertLess(float(values["ELAPSED"]), 15)
        print(f"观察(网关内存)：净峰值 {peak} 字节 ({peak / 1024 / 1024:.3f} MiB)，"
              f"迟到订阅取到 {late} 条，耗时 {values['ELAPSED']} 秒")


if __name__ == "__main__":
    unittest.main()
