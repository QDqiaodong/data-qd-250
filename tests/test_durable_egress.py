import json
import os
import random
import subprocess
import sys
import tempfile
import unittest

from egress import (DeliveryUncertain, DurableEgress, Egress, QueueFull)

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CRASH_CHILD = os.path.join(PROJECT_DIR, "tests", "durable_crash_child.py")
COST_CHILD = os.path.join(PROJECT_DIR, "tests", "durable_cost_child.py")
QUANTA = {"A": 4, "B": 2, "C": 2}


def populate(eg):
    """验收统一初态：A 的 a1/aaa，B 的 b1/b2，C 的 c1。"""
    eg.enqueue("A", b"a1")
    eg.enqueue("A", b"aaa")
    eg.enqueue("B", b"b1")
    eg.enqueue("B", b"b2")
    eg.enqueue("C", b"c1")


def accept(flow, attempt_id, payload):
    return len(payload)


def collect(seen):
    def send(flow, attempt_id, payload):
        seen.append((flow, attempt_id, payload))
        return len(payload)
    return send


def run_crash_child(state_dir, record_path, mode):
    proc = subprocess.run(
        [sys.executable, CRASH_CHILD, PROJECT_DIR, state_dir, record_path, mode],
        capture_output=True, text=True, timeout=60)
    if proc.returncode != 0:
        raise AssertionError(
            f"crash child exited {proc.returncode}\n{proc.stdout}\n{proc.stderr}")


class ReopenAndRetryTest(unittest.TestCase):
    def test_send_close_reopen_next_is_b1(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, QUANTA)
            populate(eg)
            seen = []
            self.assertEqual(eg.send_next(collect(seen)), ("A", 2))
            self.assertEqual(seen, [("A", 1, b"a1")])
            eg.close()
            eg = DurableEgress(state, QUANTA)
            self.assertEqual(eg.send_next(collect(seen)), ("B", 2))
            self.assertEqual(seen[-1], ("B", 2, b"b1"))
            eg.close()
            print(f"观察：a1 确认后关闭重开，下一次回调实见 {seen[-1][2]}，"
                  f"编号 {seen[-1][1]}")

    def test_blockingioerror_retry_same_packet_fresh_attempt_id(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, QUANTA)
            populate(eg)
            eg.send_next(accept)
            eg.close()
            eg = DurableEgress(state, QUANTA)
            calls = []

            def blocked(flow, attempt_id, payload):
                calls.append((flow, attempt_id, payload))
                raise BlockingIOError("local egress would block")

            with self.assertRaises(BlockingIOError):
                eg.send_next(blocked)
            self.assertEqual(calls, [("B", 2, b"b1")])
            # 报文与 DRR 顺序不变：下一次仍见 b1，但编号不同。
            seen = []
            self.assertEqual(eg.send_next(collect(seen)), ("B", 2))
            self.assertEqual(seen[0][2], b"b1")
            self.assertNotEqual(seen[0][1], calls[0][1])
            # 后续顺序与普通 Egress 一致：c1、aaa、b2。
            rest = []
            while True:
                result = eg.send_next(collect(rest))
                if result is None:
                    break
            self.assertEqual([p for _, _, p in rest], [b"c1", b"aaa", b"b2"])
            eg.close()
            print(f"观察：BlockingIOError 拒收编号 {calls[0][1]}，重试仍见 b1 "
                  f"但编号变为 {seen[0][1]}，其后顺序 c1、aaa、b2")


class CrashRecoveryTest(unittest.TestCase):
    def test_crash_inside_callback_marks_only_b_uncertain(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            record_path = os.path.join(tmp, "record.json")
            eg = DurableEgress(state, QUANTA)
            populate(eg)
            eg.send_next(accept)  # a1 确认后关闭
            eg.close()
            run_crash_child(state, record_path, "accepted")
            with open(record_path, encoding="utf-8") as fh:
                record = json.load(fh)
            self.assertEqual(record["flow"], "B")
            self.assertEqual(record["payload"], "b1")
            self.assertEqual(record["attempt_id"], 2)
            eg = DurableEgress(state, QUANTA)
            # 重新打开：只报告 B 待核对，B 仍计 4 字节，下一包改为 c1。
            self.assertEqual(eg.uncertain(), {"B": 2})
            self.assertEqual(eg.queued_bytes("B"), 4)
            seen = []
            self.assertEqual(eg.send_next(collect(seen)), ("C", 2))
            self.assertEqual([p for _, _, p in seen], [b"c1"])
            self.assertEqual(seen[0][1], 3)  # 编号在崩溃后也不重复
            eg.close()
            print(f"观察：子进程在收到 b1 后退出（编号 {record['attempt_id']}），"
                  f"重开恢复清单 {record['flow']} 待核对，下一包改发 c1，B 仍计 4 字节")

    def test_settle_accepted_and_rejected_branches(self):
        for accepted in (False, True):
            with self.subTest(accepted=accepted), tempfile.TemporaryDirectory() as tmp:
                state = os.path.join(tmp, "st")
                record_path = os.path.join(tmp, "record.json")
                eg = DurableEgress(state, QUANTA)
                populate(eg)
                eg.send_next(accept)
                eg.close()
                # 两份独立初态分别模拟出口已接收 / 未接收。
                run_crash_child(state, record_path,
                                "accepted" if accepted else "rejected")
                with open(record_path, encoding="utf-8") as fh:
                    record = json.load(fh)
                attempt_id = record["attempt_id"]
                eg = DurableEgress(state, QUANTA)
                self.assertEqual(eg.uncertain(), {"B": attempt_id})
                self.assertEqual(eg.send_next(accept), ("C", 2))  # c1
                eg.enqueue("B", b"b3")
                self.assertEqual(eg.queued_bytes("B"), 6)
                # 串流（C 不欠核对）、已确认的旧编号、未登记编号：一律
                # ValueError，既不能解开隔离，也不能移除报文。
                for bad in (("C", attempt_id), ("B", 1), ("B", attempt_id + 1000)):
                    with self.assertRaises(ValueError):
                        eg.settle(*bad, accepted=True)
                self.assertEqual(eg.uncertain(), {"B": attempt_id})
                self.assertEqual(eg.queued_bytes("B"), 6)
                eg.settle("B", attempt_id, accepted=accepted)
                self.assertEqual(eg.uncertain(), {})
                eg.close()
                eg = DurableEgress(state, QUANTA)
                # 即使 B 已解除隔离，下一包仍为 aaa。
                seen = []
                self.assertEqual(eg.send_next(collect(seen)), ("A", 3))
                self.assertEqual(seen[-1][2], b"aaa")
                rest = []
                while True:
                    result = eg.send_next(collect(rest))
                    if result is None:
                        break
                payloads = [p for _, _, p in rest]
                if accepted:
                    self.assertEqual(payloads, [b"b2", b"b3"])
                else:
                    self.assertEqual(payloads, [b"b1", b"b2", b"b3"])
                eg.close()
                print(f"观察(accepted={accepted})：按编号 {attempt_id} 核对并重开后，"
                      f"下一包仍为 aaa，其后 B 流发出 {payloads}")


class UncertainSemanticsTest(unittest.TestCase):
    def test_invalid_callback_return_marks_uncertain(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, {"A": 4})
            for bad in (0, 1, True, None, "2"):
                eg.enqueue("A", b"a1")
                with self.assertRaises(DeliveryUncertain) as ctx:
                    eg.send_next(lambda f, a, p, _bad=bad: _bad)
                self.assertEqual(ctx.exception.flow, "A")
                attempt_id = ctx.exception.attempt_id
                self.assertEqual(eg.uncertain(), {"A": attempt_id})
                self.assertEqual(eg.queued_bytes("A"), 2)
                # 唯一的流被隔离时不回调。
                self.assertIsNone(eg.send_next(accept))
                # 确认未接收：原报文仍在队首，解除隔离后重发同一报文、编号换新。
                eg.settle("A", attempt_id, accepted=False)
                self.assertEqual(eg.uncertain(), {})
                seen = []
                self.assertEqual(eg.send_next(collect(seen)), ("A", 2))
                self.assertEqual(seen[0][2], b"a1")
                self.assertNotEqual(seen[0][1], attempt_id)
            eg.close()
            print("观察：非法返回（短写/布尔/None/字符串）一律 DeliveryUncertain，"
                  "核对未接收后原报文换新编号重发")

    def test_only_uncertain_flows_no_callback(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, {"A": 4, "B": 2})
            eg.enqueue("A", b"a1")
            eg.enqueue("B", b"b1")
            with self.assertRaises(DeliveryUncertain):
                eg.send_next(lambda f, a, p: 0)  # A 的 a1 结果不明
            with self.assertRaises(DeliveryUncertain):
                eg.send_next(lambda f, a, p: 0)  # B 的 b1 结果不明
            self.assertEqual(eg.uncertain(), {"A": 1, "B": 2})
            calls = []
            self.assertIsNone(eg.send_next(collect(calls)))
            self.assertEqual(calls, [])
            eg.close()
            eg = DurableEgress(state, {"A": 4, "B": 2})
            self.assertEqual(eg.uncertain(), {"A": 1, "B": 2})
            self.assertIsNone(eg.send_next(collect(calls)))
            self.assertEqual(calls, [])
            # 核对解除后立即可发：A 确认接收（移除），B 确认未接收（保留重发）。
            eg.settle("A", 1, accepted=True)
            eg.settle("B", 2, accepted=False)
            self.assertEqual(eg.send_next(accept), ("B", 2))
            self.assertIsNone(eg.send_next(accept))
            eg.close()
            print("观察：所有流都待核对时 send_next 返回 None 且不回调；"
                  "核对后按解除结果恢复发送")

    def test_uncertain_flow_keeps_capacity_and_fifo_position(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, {"A": 4}, flow_limit=6, frame_limit=4)
            eg.enqueue("A", b"a1")
            eg.enqueue("A", b"aaa")
            with self.assertRaises(DeliveryUncertain):
                eg.send_next(lambda f, a, p: 0)
            self.assertEqual(eg.queued_bytes("A"), 5)
            # 待核对的流仍能按容量接收新报文：剩 1 字节空位。
            eg.enqueue("A", b"z")
            self.assertEqual(eg.queued_bytes("A"), 6)
            with self.assertRaises(QueueFull):
                eg.enqueue("A", b"y")
            # 确认未接收：FIFO 顺序 a1、aaa、z，后续报文不得越过队首。
            eg.settle("A", 1, accepted=False)
            seen = []
            while True:
                result = eg.send_next(collect(seen))
                if result is None:
                    break
            self.assertEqual([p for _, _, p in seen], [b"a1", b"aaa", b"z"])
            eg.close()
            print("观察：待核对队首计入 queued_bytes 与容量；解除隔离后 FIFO 原样续发")


class CapacityAndConfigTest(unittest.TestCase):
    def test_capacity_boundaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, {"F": 1}, flow_limit=8, frame_limit=4)
            eg.enqueue("F", b"abcd")
            eg.enqueue("F", b"efgh")  # 恰好用满 8 字节
            with self.assertRaises(QueueFull):
                eg.enqueue("F", b"x")
            with self.assertRaises(ValueError):
                eg.enqueue("F", b"12345")  # 超过 frame_limit
            with self.assertRaises(ValueError):
                eg.enqueue("F", b"")
            with self.assertRaises(ValueError):
                eg.enqueue("F", "ab")
            with self.assertRaises(KeyError):
                eg.enqueue("G", b"x")
            with self.assertRaises(KeyError):
                eg.queued_bytes("G")
            self.assertEqual(eg.send_next(accept), ("F", 4))
            self.assertEqual(eg.send_next(accept), ("F", 4))
            eg.enqueue("F", b"tail")
            self.assertEqual(eg.queued_bytes("F"), 4)
            eg.close()
            print("观察：flow_limit 恰好用满可入队、超 1 字节即 QueueFull；"
                  "超 frame_limit / 空报文 / 非 bytes 报 ValueError，未知流 KeyError")

    def test_directory_message_cap_256(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, {"F": 1})
            for _ in range(256):
                eg.enqueue("F", b"x")
            with self.assertRaises(QueueFull):
                eg.enqueue("F", b"x")
            self.assertEqual(eg.queued_bytes("F"), 256)
            eg.close()
            eg = DurableEgress(state, {"F": 1})
            self.assertEqual(eg.queued_bytes("F"), 256)
            eg.send_next(accept)
            eg.enqueue("F", b"y")  # 发出一条后空位可再用
            eg.close()
            print("观察：全目录至多留存 256 条报文，第 257 条 QueueFull，"
                  "重开后限额与存量仍然有效")

    def test_config_mismatch_and_recovery_with_original(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, {"A": 4}, flow_limit=16, frame_limit=8)
            eg.enqueue("A", b"a1")
            eg.close()
            mismatches = (
                {"quanta": {"A": 5}},
                {"quanta": {"A": 4, "B": 1}},
                {"quanta": {"A": 4}, "flow_limit": 32},
                {"quanta": {"A": 4}, "frame_limit": 4},
            )
            for kwargs in mismatches:
                kwargs.setdefault("quanta", {"A": 4})
                kwargs.setdefault("flow_limit", 16)
                kwargs.setdefault("frame_limit", 8)
                with self.assertRaises(ValueError):
                    DurableEgress(state, **kwargs)
            # 配置不符不影响原状态：仍可用原配置打开。
            eg = DurableEgress(state, {"A": 4}, flow_limit=16, frame_limit=8)
            self.assertEqual(eg.queued_bytes("A"), 2)
            self.assertEqual(eg.send_next(accept), ("A", 2))
            eg.close()
            print("观察：量子/流集合/容量任一不符均报 ValueError，"
                  "原状态用原配置重开后报文原样发出")

    def test_invalid_config_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            for quanta in ({}, {f"f{i}": 1 for i in range(33)}, {"": 1},
                           {"é" * 33: 1},  # UTF-8 66 字节 > 64
                           {1: 1}, {"A": 0}, {"A": 65508}, {"A": True},
                           {"A": 1.0}):
                with self.assertRaises(ValueError):
                    DurableEgress(os.path.join(tmp, "x"), quanta)
            DurableEgress(os.path.join(tmp, "ok"), {"é" * 32: 1}).close()  # 恰好 64 字节
            for limits in ({"flow_limit": 0}, {"flow_limit": 32769},
                           {"flow_limit": True}, {"frame_limit": 0},
                           {"frame_limit": 8193}, {"frame_limit": True},
                           {"flow_limit": 4, "frame_limit": 8}):
                with self.assertRaises(ValueError):
                    DurableEgress(os.path.join(tmp, "y"), {"A": 1}, **limits)
            print("观察：流数 1–32、流名非空且 UTF-8 至多 64 字节、量子 1–65507、"
                  "容量边界与布尔值一律校验")


class AttemptIdTest(unittest.TestCase):
    def test_attempt_ids_unique_across_failures_and_reopen(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, QUANTA)
            populate(eg)
            ids = []
            ids.append(self._send_and_record(eg))  # a1，编号 1
            with self.assertRaises(BlockingIOError):
                def blocked(flow, attempt_id, payload):
                    ids.append(attempt_id)
                    raise BlockingIOError
                eg.send_next(blocked)  # b1 被拒，编号 2
            with self.assertRaises(DeliveryUncertain):
                def bad(flow, attempt_id, payload):
                    ids.append(attempt_id)
                    return 0
                eg.send_next(bad)  # b1 结果不明，编号 3
            eg.settle("B", ids[-1], accepted=False)
            ids.append(self._send_and_record(eg))  # b1 重发，编号 4
            eg.close()
            eg = DurableEgress(state, QUANTA)
            ids.append(self._send_and_record(eg))  # c1，编号 5
            eg.close()
            self.assertEqual(len(ids), len(set(ids)))
            self.assertTrue(all(1 <= i <= (1 << 63) - 1 for i in ids))
            print(f"观察：成功/拒收/结果不明/重开后的尝试编号 {ids} 互不重复")

    @staticmethod
    def _send_and_record(eg):
        seen = []
        eg.send_next(collect(seen))
        return seen[0][1]

    def test_attempt_id_overflow_raises_before_callback(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, {"A": 1})
            eg.enqueue("A", b"aa")
            eg.enqueue("A", b"bb")
            eg._next_attempt_id = (1 << 63) - 1
            seen = []
            self.assertEqual(eg.send_next(collect(seen)), ("A", 2))
            self.assertEqual(seen[0][1], (1 << 63) - 1)
            with self.assertRaises(OverflowError):
                eg.send_next(lambda f, a, p: self.fail("耗尽后不得调用出口"))
            eg.close()
            print("观察：编号空间耗尽时在调用出口前抛 OverflowError")


class SettleValidationTest(unittest.TestCase):
    def test_settle_argument_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, QUANTA)
            populate(eg)
            with self.assertRaises(DeliveryUncertain):
                eg.send_next(lambda f, a, p: 0)
            with self.assertRaises(KeyError):
                eg.settle("Z", 1, accepted=True)
            for bad_accepted in (1, 0, "yes", None):
                with self.assertRaises(ValueError):
                    eg.settle("A", 1, accepted=bad_accepted)
            for bad_id in (True, 1.0, "1", None, 2, 999):
                with self.assertRaises(ValueError):
                    eg.settle("A", bad_id, accepted=True)
            self.assertEqual(eg.uncertain(), {"A": 1})
            self.assertEqual(eg.queued_bytes("A"), 5)
            eg.settle("A", 1, accepted=True)  # 确认接收：只移除队首一次
            self.assertEqual(eg.queued_bytes("A"), 3)
            with self.assertRaises(ValueError):
                eg.settle("A", 1, accepted=True)  # 已核对的编号立即过期
            eg.close()
            print("观察：accepted 只收严格布尔；过期/串流/未登记编号 ValueError "
                  "且无副作用；确认接收只移除队首一次")

    def test_uncertain_returns_independent_copy(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, QUANTA)
            populate(eg)
            with self.assertRaises(DeliveryUncertain):
                eg.send_next(lambda f, a, p: 0)
            snapshot = eg.uncertain()
            snapshot["B"] = 999
            self.assertEqual(eg.uncertain(), {"A": 1})
            eg.close()

    def test_open_does_not_send_and_close_is_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, QUANTA)
            populate(eg)
            eg.close()
            eg.close()  # 重复关闭无副作用
            eg = DurableEgress(state, QUANTA)
            # 打开目录不会隐式发包：全部留存字节原样还在。
            self.assertEqual(eg.queued_bytes("A"), 5)
            self.assertEqual(eg.queued_bytes("B"), 4)
            self.assertEqual(eg.queued_bytes("C"), 2)
            eg.close()
            for action in (lambda: eg.enqueue("A", b"x"),
                           lambda: eg.send_next(accept),
                           lambda: eg.settle("A", 1, accepted=True),
                           lambda: eg.queued_bytes("A"),
                           lambda: eg.uncertain()):
                with self.assertRaises(ValueError):
                    action()
            print("观察：打开目录不隐式发包；关闭后所有公开入口报 ValueError")

    def test_no_reentrancy_inside_callback(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            eg = DurableEgress(state, {"A": 1})
            eg.enqueue("A", b"aa")

            def callback(flow, attempt_id, payload):
                with self.assertRaises(RuntimeError):
                    eg.enqueue("A", b"b")
                with self.assertRaises(RuntimeError):
                    eg.send_next(accept)
                with self.assertRaises(RuntimeError):
                    eg.settle("A", 1, accepted=True)
                return len(payload)

            self.assertEqual(eg.send_next(callback), ("A", 2))
            eg.close()
            print("观察：回调期间重入入队/发送/核对一律 RuntimeError")


class ParityWithEgressTest(unittest.TestCase):
    def test_send_order_matches_plain_egress_across_reopens(self):
        rng = random.Random(20261128)
        quanta = {"a": 3, "b": 5, "c": 2, "d": 4}
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            plain = Egress(quanta, flow_limit=64, frame_limit=16)
            durable = DurableEgress(state, quanta, flow_limit=64, frame_limit=16)
            plain_order, durable_order = [], []
            reopens = 0
            for _ in range(300):
                action = rng.randrange(10)
                if action < 4:
                    flow = rng.choice(sorted(quanta))
                    payload = bytes(rng.randrange(256)
                                    for _ in range(rng.randrange(2, 17)))
                    try:
                        plain.enqueue(flow, payload)
                    except QueueFull:
                        with self.assertRaises(QueueFull):
                            durable.enqueue(flow, payload)
                    else:
                        durable.enqueue(flow, payload)
                elif action < 9:
                    expected = plain.send_next(len)
                    self.assertEqual(durable.send_next(accept), expected)
                    if expected is not None:
                        plain_order.append(expected)
                        durable_order.append(expected)
                else:
                    durable.close()
                    durable = DurableEgress(state, quanta,
                                            flow_limit=64, frame_limit=16)
                    reopens += 1
            while True:
                expected = plain.send_next(len)
                self.assertEqual(durable.send_next(accept), expected)
                if expected is None:
                    break
                plain_order.append(expected)
                durable_order.append(expected)
            self.assertEqual(plain_order, durable_order)
            for flow in quanta:
                self.assertEqual(plain.queued_bytes(flow), durable.queued_bytes(flow))
            durable.close()
            print(f"观察：随机序列（含 {reopens} 次关闭重开）与普通 Egress "
                  f"逐包顺序完全一致，共 {len(durable_order)} 包")


class UnattendedDiskCostTest(unittest.TestCase):
    def test_disk_usage_and_write_budget(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = os.path.join(tmp, "st")
            proc = subprocess.run(
                [sys.executable, COST_CHILD, PROJECT_DIR, state],
                capture_output=True, text=True, timeout=600)
            self.assertEqual(proc.returncode, 0,
                             f"cost child failed:\n{proc.stdout}\n{proc.stderr}")
            result = json.loads(proc.stdout.strip().splitlines()[-1])
            self.assertEqual(result["sent"], 1100)
            self.assertEqual(result["recovered"], 31)
            self.assertLessEqual(result["peak"], 8 * 1024 * 1024)
            self.assertLessEqual(result["written"], 192 * 1024 * 1024)
            print(f"观察：磁盘占用峰值 {result['peak']} 字节（上限 8 MiB），"
                  f"1100 次入队与发送写入量 {result['written']} 字节（预算 192 MiB），"
                  f"恢复清单 {result['recovered']} 条")


if __name__ == "__main__":
    unittest.main(verbosity=2)
