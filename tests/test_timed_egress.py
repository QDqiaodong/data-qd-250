import unittest

from egress import (DeadlineInfeasible, DeadlineOverrun, Egress, QueueFull,
                   TimedEgress)


def build_egress(tight=False):
    """验收场景初态：P/S/T 量子 2/1/3；控制流 A、B 两条承诺。"""
    t = 10 ** 12
    eg = TimedEgress({"P": 2, "S": 1, "T": 3, "A": 1, "B": 1, "C": 1})
    eg.enqueue("P", b"ppp")
    eg.enqueue("P", b"zz")
    eg.enqueue("S", b"ss")
    eg.enqueue_due("A", b"a1", t + 12, now=t)
    eg.enqueue_due("A", b"a2", t + (6 if tight else 7), now=t)
    eg.enqueue_due("B", b"bbb", t + 10, now=t)
    return eg, t


class TimedAdmissionTest(unittest.TestCase):
    def test_commitment_checked_as_a_whole_fifo_and_deadlines(self):
        eg, t = build_egress()
        # cccc 自己在 t 发、t+4 完成，单独看来得及，但加入后整组承诺不可行。
        with self.assertRaises(DeadlineInfeasible):
            eg.enqueue_due("C", b"cccc", t + 9, now=t)
        # 被拒的 C 已配置但无控制积压：撤下返回 0，未知流名才报 KeyError。
        self.assertEqual(eg.cancel_due("C"), 0)
        with self.assertRaises(KeyError):
            eg.cancel_due("Z")
        self.assertEqual(eg._due_total, 3)
        self.assertEqual(eg.queued_bytes("P"), 5)
        print("观察：cccc 即使自身来得及，破坏整组 FIFO 承诺仍被拒绝，队列无任何变化")

    def test_naive_edf_crossing_predecessor_is_rejected(self):
        # 同一控制流 FIFO：后写的短报文截止更早，也不能越过同流前件。
        eg = TimedEgress({"A": 1})
        eg.enqueue_due("A", b"aaaa", 8, now=0)
        with self.assertRaises(DeadlineInfeasible):
            eg.enqueue_due("A", b"b", 1, now=0)
        self.assertEqual(eg._due_total, 1)
        print("观察：按原始截止时间 EDF 会越过同流前件，Lawler 整组判定拒绝第二条")

    def test_deadline_equal_to_finish_is_on_time(self):
        eg = TimedEgress({"A": 1})
        eg.enqueue_due("A", b"abc", 3, now=0)  # 完成时刻恰为 3
        seen = []
        result = eg.run_one(0, lambda p: (seen.append(p), len(p))[1])
        self.assertEqual(result, ("due", "A", 3, 3))
        self.assertEqual(seen, [b"abc"])
        print("观察：截止时间等于预计完成时刻仍算按期，控制帧成功发出")

    def test_validation_and_bounds(self):
        with self.assertRaises(ValueError):
            TimedEgress({i: 1 for i in range(4097)})
        eg = TimedEgress({"A": 1, "B": 2})
        with self.assertRaises(KeyError):
            eg.enqueue_due("X", b"x", 10, now=0)
        with self.assertRaises(KeyError):
            eg.enqueue("X", b"x")
        for bad_now in (-1, 1.0, True, False):
            with self.assertRaises(ValueError):
                eg.enqueue_due("A", b"x", 10, now=bad_now)
        for bad_deadline in (-1, 2.0, True, False):
            with self.assertRaises(ValueError):
                eg.enqueue_due("A", b"x", bad_deadline, now=0)
        for bad_frame in (b"", b"x" * 65508, "bytes"):
            with self.assertRaises(ValueError):
                eg.enqueue_due("A", bad_frame, 10 ** 9, now=0)
            with self.assertRaises(ValueError):
                eg.enqueue("A", bad_frame)
        # 有效时刻已观察：随后拒绝不允许时钟倒退。
        with self.assertRaises(DeadlineInfeasible):
            eg.enqueue_due("A", b"aaaa", 1, now=5)
        with self.assertRaises(ValueError):
            eg.run_one(4, len)
        print("观察：未知流 KeyError；非法帧/越界配置/布尔时刻 ValueError；now 不可倒退")

    def test_due_queue_cap_256_independent_of_flow_bytes(self):
        eg = TimedEgress({i: 1 for i in range(8)}, frame_limit=65507)
        for i in range(256):
            eg.enqueue_due(i % 8, b"x", 10 ** 9, now=0)
        self.assertEqual(eg._due_total, 256)
        with self.assertRaises(QueueFull):
            eg.enqueue_due(0, b"y", 10 ** 9, now=0)
        # 控制队列数量上限独立于普通流字节限额：普通队列仍可正常入队。
        eg.enqueue(0, b"ordinary")
        self.assertEqual(eg.queued_bytes(0), 8)
        self.assertEqual(eg.cancel_due(0), 32)
        eg.enqueue_due(0, b"z", 10 ** 9, now=0)  # 撤下后空位可再用
        self.assertEqual(eg._due_total, 225)
        print("观察：控制队列合计 256 条上限独立生效，满时报 QueueFull，不影响普通字节队列")

    def test_ordinary_flow_capacity_still_uses_egress_limits(self):
        eg = TimedEgress({"A": 1}, flow_limit=4, frame_limit=4)
        eg.enqueue("A", b"abcd")
        with self.assertRaises(QueueFull):
            eg.enqueue("A", b"e")
        self.assertEqual(eg.queued_bytes("A"), 4)
        print("观察：普通流容量与帧限制沿用 Egress，满时报 QueueFull")


class TimedScenarioOneTest(unittest.TestCase):
    def _run_due_phase(self, eg, t, start):
        seen, returns = [], []

        def step(now):
            r = eg.run_one(now, lambda p: (seen.append(p), len(p))[1])
            returns.append(r)
            return r

        now = start
        while eg._due:
            lane, flow, size, finish = step(now)
            self.assertEqual(lane, "due")
            self.assertEqual(finish, now + size)
            now = finish
        return seen, returns

    def test_loose_branch_full_sequence(self):
        eg, t = build_egress(tight=False)
        seen, returns = [], []

        def send(payload):
            seen.append(payload)
            return len(payload)

        # t 时刻第一条：ppp 先于控制帧仍可兑现全部承诺。
        r = eg.run_one(t, send)
        self.assertEqual(r, ("ordinary", "P", 3, t + 3))
        self.assertEqual(seen, [b"ppp"])
        # 两边完成第一条后才给 T 入队。
        eg.enqueue("T", b"ttt")
        # t+1 出口仍占用：不回调，返回 None。
        calls = []
        self.assertIsNone(eg.run_one(t + 1, lambda p: (calls.append(p), len(p))[1]))
        self.assertEqual(calls, [])
        # 此时不能把一字节、截止 t+4 的 C 报文纳入已有承诺。
        with self.assertRaises(DeadlineInfeasible):
            eg.enqueue_due("T", b"c", t + 4, now=t + 1)
        print(f"观察(宽松)：首包 {seen[-1]} 返回 {r}；t+1 出口占用不回调，新控制承诺被拒绝")

        due_seen, due_returns = self._run_due_phase(eg, t, t + 3)
        self.assertEqual(due_seen, [b"a1", b"a2", b"bbb"])
        for (_, flow, size, finish), payload in zip(due_returns, due_seen):
            self.assertEqual(size, len(payload))
        finishes = [r[3] - t for r in due_returns]
        self.assertEqual(finishes, [5, 7, 10])  # 均不越各自截止 12/7/10
        seen.extend(due_seen)
        print(f"观察(宽松)：控制帧顺序 {due_seen}，相对完成时刻 {finishes}")

        # 控制帧清空后的普通 DRR：ss、ttt、zz。
        ordinary = []
        now = t + 10
        while True:
            r = eg.run_one(now, send)
            if r is None:
                break
            self.assertEqual(r[0], "ordinary")
            ordinary.append(r[1])
            now = r[3]
        self.assertEqual(ordinary, ["S", "T", "P"])
        self.assertEqual(seen, [b"ppp", b"a1", b"a2", b"bbb", b"ss", b"ttt", b"zz"])
        self.assertIsNone(eg.run_one(now, send))
        print(f"观察(宽松)：控制清空后普通顺序 {ordinary}（ss、ttt、zz），空队列返回 None")

    def test_tight_branch_skips_ineligible_flow_without_stealing_quantum(self):
        eg, t = build_egress(tight=True)
        seen, returns = [], []

        def failing_send(payload):
            raise BlockingIOError("egress temporarily unwritable")

        # 收紧分支：P 不合格（3 字节放不下 t+3 的最迟起点），跳过且不加量子，
        # S 的 ss 合格并成为第一条。
        with self.assertRaises(BlockingIOError):
            eg.run_one(t, failing_send)
        # 短写同样不离队、不改调度。
        with self.assertRaises(OSError):
            eg.run_one(t, lambda _: 1)
        self.assertEqual(eg.queued_bytes("S"), 2)
        self.assertEqual(eg._flows["P"].credit, 0)

        def send(payload):
            seen.append(payload)
            return len(payload)

        r = eg.run_one(t, send)  # 重试仍看见 ss
        self.assertEqual(r, ("ordinary", "S", 2, t + 2))
        self.assertEqual(seen, [b"ss"])
        self.assertEqual(eg._flows["P"].credit, 0)  # 不合格的 P 从未被加量子
        eg.enqueue("T", b"ttt")
        print(f"观察(收紧)：首包跳过不合格的 P 发出 {seen[-1]}；异常/短写后重试结果不变，"
              f"P 余额仍为 {eg._flows['P'].credit}")

        due_seen, _ = self._run_due_phase(eg, t, t + 2)
        self.assertEqual(due_seen, [b"a1", b"a2", b"bbb"])
        seen.extend(due_seen)

        ordinary = []
        now = t + 9
        while True:
            r = eg.run_one(now, send)
            if r is None:
                break
            ordinary.append(r[1])
            now = r[3]
        # 若给不合格的 P 偷加量子，P 会在恢复后插到 T 前面。
        self.assertEqual(ordinary, ["T", "P", "P"])
        self.assertEqual(seen, [b"ss", b"a1", b"a2", b"bbb", b"ttt", b"ppp", b"zz"])
        print(f"观察(收紧)：控制清空后普通顺序 {ordinary}（ttt、ppp、zz），P 未偷到量子")

    def test_loose_branch_second_send_blocked_until_busy_until(self):
        eg, t = build_egress(tight=False)
        seen = []
        eg.run_one(t, lambda p: (seen.append(p), len(p))[1])
        eg.enqueue("T", b"ttt")
        for now in (t + 1, t + 2):
            self.assertIsNone(eg.run_one(now, lambda p: (_ for _ in ()).throw(
                AssertionError("callback must not run while egress is busy"))))
        print("观察：出口占用期间（t+1、t+2）run_one 一律返回 None 且不触发回调")


class TimedScenarioTwoTest(unittest.TestCase):
    def test_late_call_overrun_cancel_and_resume(self):
        eg, t = build_egress(tight=False)
        calls = []
        with self.assertRaises(DeadlineOverrun):
            eg.run_one(t + 4, lambda p: (calls.append(p), len(p))[1])
        self.assertEqual(calls, [])  # 不尝试发送任何帧
        # 控制帧一条都没被偷偷移除。
        self.assertEqual(eg._due_total, 3)
        print("观察：叫晚到 t+4 整组承诺不可行，抛 DeadlineOverrun 且不调用回调")

        removed = eg.cancel_due("A")
        self.assertEqual(removed, 2)
        self.assertEqual(eg.cancel_due("A"), 0)  # 再次撤下返回 0
        self.assertEqual(eg._due_total, 1)
        seen = []

        def send(payload):
            seen.append(payload)
            return len(payload)

        r = eg.run_one(t + 4, send)  # 只剩 bbb（截止 t+10），普通 ppp 合格
        self.assertEqual(r, ("ordinary", "P", 3, t + 7))
        r = eg.run_one(t + 7, send)  # bbb t+7 发、t+10 完成，仍按期
        self.assertEqual(r, ("due", "B", 3, t + 10))
        self.assertEqual(seen, [b"ppp", b"bbb"])
        # 被拒绝的 cccc 与撤下的 a1/a2 均不得出现；继续排空普通队列。
        rest = []
        now = t + 10
        while True:
            r = eg.run_one(now, send)
            if r is None:
                break
            rest.append(r[1])
            now = r[3]
        self.assertEqual(rest, ["S", "P"])
        self.assertEqual(seen, [b"ppp", b"bbb", b"ss", b"zz"])
        print(f"观察：撤下 A 得 2 条；随后发出 {seen[:2]}，被拒/撤下报文均未出现，"
              f"尾部普通流 {rest}")

    def test_cancel_does_not_touch_running_occupation_or_ordinary_queue(self):
        eg = TimedEgress({"A": 1, "P": 1})
        eg.enqueue_due("A", b"aaaa", 100, now=0)
        eg.enqueue_due("A", b"aa", 100, now=0)  # 第二条尚未发送，可被撤下
        r = eg.run_one(0, len)                   # 发出队首控制帧，占用至 t+4
        self.assertEqual(r, ("due", "A", 4, 4))
        eg.enqueue("P", b"pp")
        # 撤下该流所有“尚未发送”的控制帧（第二条），已开始的占用不受影响。
        self.assertEqual(eg.cancel_due("A"), 1)
        self.assertEqual(eg.cancel_due("A"), 0)
        self.assertEqual(eg.queued_bytes("P"), 2)
        self.assertIsNone(eg.run_one(2, len))  # t+2 出口仍占用（至 t+4）
        self.assertIsNone(eg.run_one(3, len))
        r = eg.run_one(4, len)
        self.assertEqual(r, ("ordinary", "P", 2, 6))
        print("观察：撤下不影响已开始的出口占用，也不触碰普通队列")


class ParityWithEgressTest(unittest.TestCase):
    def test_byte_order_matches_plain_egress_without_due_backlog(self):
        quanta = {"a": 4, "b": 2, "c": 3}
        plain = Egress(quanta, flow_limit=64, frame_limit=16)
        timed = TimedEgress(quanta, flow_limit=64, frame_limit=16)
        frames = [("a", b"aaa"), ("a", b"aaaaa"), ("b", b"bb"),
                  ("c", b"ccc"), ("c", b"c"), ("b", b"bbbb")]
        for flow, payload in frames:
            plain.enqueue(flow, payload)
            timed.enqueue(flow, payload)
        plain_order, timed_order, timed_seen = [], [], []
        now = 0
        while True:
            r = timed.run_one(now, lambda p: (timed_seen.append(p), len(p))[1])
            if r is None:
                break
            timed_order.append((r[1], r[2]))
            now = r[3]
        while True:
            r = plain.send_next(len)
            if r is None:
                break
            plain_order.append(r)
        self.assertEqual(timed_order, plain_order)
        # 每个入队报文恰好发送一次：按 DRR 顺序拼接的字节与回调实参一致。
        payload_by_index = {i: payload for i, (_, payload) in enumerate(frames)}
        self.assertEqual(len(timed_seen), len(frames))
        self.assertEqual(sorted(timed_seen), sorted(payload_by_index.values()))
        self.assertIsNone(timed.run_one(now, len))
        print(f"观察：无控制积压时 TimedEgress 与 Egress 逐包顺序一致 {timed_order}")

    def test_short_write_and_empty_queue(self):
        timed = TimedEgress({"a": 4}, flow_limit=8, frame_limit=8)
        timed.enqueue("a", b"one!")
        with self.assertRaises(OSError):
            timed.run_one(0, lambda _: 2)       # 短写：非法整数
        with self.assertRaises(OSError):
            timed.run_one(0, lambda _: True)    # 布尔不接受
        self.assertEqual(timed.queued_bytes("a"), 4)
        r = timed.run_one(0, len)
        self.assertEqual(r, ("ordinary", "a", 4, 4))
        self.assertIsNone(timed.run_one(4, len))  # 空队列不回调
        print("观察：短写/布尔返回报 OSError 且不离队；空队列 run_one 返回 None")

    def test_callback_exception_propagates_and_state_unchanged(self):
        timed = TimedEgress({"a": 4, "b": 4})
        timed.enqueue("a", b"aaaa")
        timed.enqueue("b", b"bb")
        before = (list(timed._active),
                  {f: (list(s.pending), s.credit) for f, s in timed._flows.items()})
        with self.assertRaises(BlockingIOError):
            timed.run_one(0, lambda _: (_ for _ in ()).throw(BlockingIOError()))
        after = (list(timed._active),
                 {f: (list(s.pending), s.credit) for f, s in timed._flows.items()})
        self.assertEqual(before, after)
        r = timed.run_one(0, len)  # 同一时刻可再试
        self.assertEqual(r, ("ordinary", "a", 4, 4))
        print("观察：回调异常原样传播，队列与调度不变，同一时刻重试成功")

    def test_no_reentrancy_inside_callback(self):
        timed = TimedEgress({"a": 1})
        timed.enqueue("a", b"aa")

        def callback(_):
            with self.assertRaises(RuntimeError):
                timed.enqueue("a", b"b")
            with self.assertRaises(RuntimeError):
                timed.run_one(0, len)
            return 2

        self.assertEqual(timed.run_one(0, callback), ("ordinary", "a", 2, 2))
        print("观察：回调期间重入入队/调度一律 RuntimeError，单所有者约束生效")

    def test_unfinished_visit_carries_with_ineligible_anchor_ahead(self):
        # 锚点流 X 的队首帧始终不合格（留在活跃队列前端不动）；属主流 A 连续
        # 两次被选中时，第二次不得因“不在队首”而被重复加量子。
        eg = TimedEgress({"X": 1, "A": 2})
        eg.enqueue("X", b"x" * 8)           # 8 字节，threshold=7 时始终不合格
        eg.enqueue("A", b"aaa")             # 3 字节，量子 2
        eg.enqueue("A", b"aaaa")            # 4 字节
        # 控制帧（2 字节，截止 t+9）使 threshold=7：8 字节的 X 普通帧始终
        # 不合格（now+8>7），3 字节（t=0）与 4 字节（t=3，3+4<=7）的 A 帧合格。
        eg.enqueue_due("X", b"dd", 9, now=0)
        # 第一次选 A：加量子 2，不够 3 -> 轮转 A 到 X 之后；再访问加量子 2（共 4），
        # 发出 aaa，余额 4-3=1；A 仍有积压且未结束访问，属主流保持为 A。
        r = eg.run_one(0, len)
        self.assertEqual(r, ("ordinary", "A", 3, 3))
        self.assertEqual(eg._flows["A"].credit, 1)
        self.assertEqual(eg._visit_owner, "A")
        self.assertEqual(list(eg._active), ["X", "A"])  # X 锚点未被移动
        # 第二次：A 仍是合格属主流（前方有不合格的 X），延续访问不加量子，
        # 余额 1 不够 4 -> 轮转后再加量子，而不是先偷加一次。
        r = eg.run_one(3, len)
        self.assertEqual(r, ("ordinary", "A", 4, 7))
        # 若被偷加量子，A 会在更早的访问序号发出并留下不同余额；这里严格核对
        # 整个过程 A 只在每次“新访问”加一次量子。
        self.assertEqual(eg._flows["A"].credit, 0)
        self.assertEqual(eg.queued_bytes("A"), 0)
        print("观察：不合格锚点 X 固定在前，属主流 A 的未结束访问延续时不重复加量子")


if __name__ == "__main__":
    unittest.main(verbosity=2)
