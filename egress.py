"""Single-owner weighted deficit round robin for bounded datagram queues.

除逐包的 :meth:`Egress.send_next` 外，出口还支持非阻塞批量出口
:meth:`Egress.send_batch`：内核可以只确认一个批次的前缀，未确认的
尾部不会提前产生任何调度副作用。:meth:`Egress.reserve` 等一组接口允许
生产者提前预留本流下一条报文的字节容量。

:class:`TimedEgress` 在同一出口上增加两类独立 FIFO：普通流沿用按字节
DRR，控制流在 :meth:`TimedEgress.enqueue_due` 接收时即通过 Lawler
反向调度验证整组截止时间承诺；普通帧只有在不破坏任何控制承诺时才会
被调度。

调度器是单所有者、不可重入的：回调期间不得再次调用同一出口的入队、
预留或发送接口。确认仅表示本地出口接收了这些数据报，不代表远端收到。
"""

from collections import deque
from dataclasses import dataclass, field


class QueueFull(Exception):
    pass


class DeadlineInfeasible(Exception):
    """接收阶段即可判定：整组控制承诺不存在满足 FIFO 与截止时间的发送顺序。"""


class DeadlineOverrun(Exception):
    """出口空闲时已接收的控制承诺整体已不可行，调用方需要显式撤下部分承诺。"""


class _Ticket:
    """一次容量预留的票据，仅由签发它的 Egress 识别。"""

    __slots__ = ("egress", "flow", "size", "ready", "finished")

    def __init__(self, egress, flow, size, ready):
        self.egress = egress
        self.flow = flow
        self.size = size
        self.ready = ready
        self.finished = False


@dataclass
class _Flow:
    quantum: int
    pending: deque = field(default_factory=deque)
    queued_bytes: int = 0
    credit: int = 0
    reserved: int = 0
    ticket: object = None


class Egress:
    def __init__(self, quanta, *, flow_limit=65507, frame_limit=65507):
        if (type(flow_limit) is not int or type(frame_limit) is not int
                or not 1 <= frame_limit <= min(flow_limit, 65507)):
            raise ValueError("invalid flow or UDP frame capacity")
        if not quanta or any(type(n) is not int or n <= 0 for n in quanta.values()):
            raise ValueError("each configured flow must have a positive quantum")
        self._flows = {name: _Flow(n) for name, n in quanta.items()}
        self._flow_limit = flow_limit
        self._frame_limit = frame_limit
        self._active = deque()
        self._started_visit = False
        self._pending_log = None

    def queued_bytes(self, flow):
        return self._flows[flow].queued_bytes

    # ------------------------------------------------------------------
    # 入队与预留
    # ------------------------------------------------------------------
    def enqueue(self, flow, payload):
        state = self._flows[flow]
        if not isinstance(payload, bytes) or not 1 <= len(payload) <= self._frame_limit:
            raise ValueError("datagram must contain 1 to frame_limit bytes")
        if state.queued_bytes + state.reserved + len(payload) > self._flow_limit:
            raise QueueFull(flow)
        if not state.pending:
            self._active.append(flow)
        state.pending.append(payload)
        state.queued_bytes += len(payload)

    def reserve(self, flow, size):
        state = self._flows[flow]
        if type(size) is not int or not 1 <= size <= self._frame_limit:
            raise ValueError("reservation size must be 1 to frame_limit bytes")
        if state.ticket is not None:
            raise QueueFull(flow)
        ready = state.queued_bytes + size <= self._flow_limit
        ticket = _Ticket(self, flow, size, ready)
        state.ticket = ticket
        state.reserved = size
        return ticket

    def reservation_ready(self, ticket):
        self._validate_ticket(ticket)
        return ticket.ready

    def enqueue_reserved(self, ticket, payload):
        state = self._validate_ticket(ticket)
        if not isinstance(payload, bytes) or len(payload) != ticket.size:
            raise ValueError("payload must be bytes exactly matching the reservation")
        if not ticket.ready:
            raise QueueFull(ticket.flow)
        flow = ticket.flow
        state.pending.append(payload)
        state.queued_bytes += len(payload)
        if len(state.pending) == 1:
            self._active.append(flow)
        ticket.finished = True
        state.ticket = None
        state.reserved = 0

    def cancel_reservation(self, ticket):
        state = self._validate_ticket(ticket)
        ticket.finished = True
        state.ticket = None
        state.reserved = 0

    def _validate_ticket(self, ticket):
        """核对票据归属与生命周期，返回对应流状态；非法票据一律 ValueError。"""
        if not isinstance(ticket, _Ticket) or ticket.egress is not self:
            raise ValueError("unknown reservation ticket")
        if ticket.finished:
            raise ValueError("reservation ticket already finished")
        state = self._flows.get(ticket.flow)
        if state is None or state.ticket is not ticket:
            raise ValueError("reservation ticket no longer valid")
        return state

    def _refresh_ticket(self, state):
        """真实空位释放后，让等待中的预留自动就绪并顶住后续普通入队。"""
        ticket = state.ticket
        if ticket is not None and not ticket.ready:
            if state.queued_bytes + ticket.size <= self._flow_limit:
                ticket.ready = True

    # ------------------------------------------------------------------
    # 调度
    # ------------------------------------------------------------------
    def send_next(self, send):
        """Try one whole datagram through send(bytes) -> int and return its flow and byte count."""
        batch = self._select(1)
        if not batch:
            return None
        name, data = batch[0]
        sent = send(data)
        if type(sent) is not int or sent != len(data):
            raise OSError("egress sink did not accept the whole datagram")
        self._replay(1)
        return name, sent

    def send_batch(self, send_many, max_packets):
        """按 DRR 顺序交付最多 max_packets 个已排队报文，仅提交被确认的前缀。

        send_many 至多被调用一次，入参为非空 ``tuple[bytes, ...]``，返回
        整数 k（0 至批长）表示完整接收的前缀长度。只有前 k 包离队、扣费
        并释放容量；k=0、非法返回或回调抛异常时调度与预留完全不变。
        """
        if type(max_packets) is not int or not 1 <= max_packets <= 64:
            raise ValueError("max_packets must be an int in 1..64")
        batch = self._select(max_packets)
        if not batch:
            return []
        accepted = send_many(tuple(data for _, data in batch))
        if (type(accepted) is not int
                or not 0 <= accepted <= len(batch)):
            raise OSError("egress sink returned an invalid prefix length")
        if accepted == 0:
            return []
        self._replay(accepted)
        return [(flow, len(data)) for flow, data in batch[:accepted]]

    def _select(self, limit):
        """在本地影子状态上模拟逐包 DRR 选择，不触碰真实队列与调度状态。

        影子状态与真实状态的任何差异都随函数返回丢弃；只有 _replay 才会
        把前 k 包对应的操作（加量子、干等期的访问补量子、轮转、离队）落到
        真实状态。当所有活跃流都不够格时，不逐个空转，而是直接算出每个流
        还需要多少次访问才能发队首包，取最少者（同值按轮转次序破平）。
        """
        active = deque(self._active)
        credit = {name: state.credit for name, state in self._flows.items()}
        started = self._started_visit
        # 每个流仍在队列中的报文（popleft 即影子离队）。
        pending = {name: deque(state.pending) for name, state in self._flows.items()}
        log = []
        picks = []

        while active and len(picks) < limit:
            name = active[0]
            state = self._flows[name]
            if not started:
                credit[name] += state.quantum
                log.append(("add", name))
                started = True
            data = pending[name][0]
            if len(data) > credit[name]:
                # v(f)=ceil(缺口/量子)：从当前信用起，f 还需多少次加量子
                # 访问才够格。队首的当前访问不会再加量子（started=True 时
                # 量子早已计入；started=False 时本次 add 事件也已计入）。
                need = {}
                for other in active:
                    q = self._flows[other].quantum
                    short = len(pending[other][0]) - credit[other]
                    need[other] = (short + q - 1) // q
                if min(need.values()) == 1:
                    # 有流再访问一次即够格：普通轮转，一轮之内必到它，
                    # 这部分步数有界（每包至多 n-1 次轮转）。
                    active.rotate(-1)
                    log.append(("rotate",))
                    started = False
                    continue
                # 真干等期：所有活跃流都还需至少两次加量子访问。
                order = list(active)
                n = len(order)
                # 队首检查失败后轮转，未来加量子访问从 order[1] 开始环行：
                # 位置 i>=1 的流占用槽 (i-1)+m*n；队首(i=0)占用 (n-1)+m*n。
                # 统一为 p(i)=(i-1) % n，f 的决定性槽位是 p+(v(f)-1)*n。
                pos = [n - 1] + list(range(n - 1))  # 按 order 位置给出 p(i)
                winner = order[0]
                win_slot = pos[0] + (need[winner] - 1) * n
                for i in range(1, n):
                    other = order[i]
                    slot = pos[i] + (need[other] - 1) * n
                    if slot < win_slot:
                        win_slot = slot
                        winner = other
                # 决定性槽位之前每个流已经历的加量子次数（不含决定性那次，
                # 它继续由常规 add 事件表达）。
                visits = {}
                for i, other in enumerate(order):
                    p = pos[i]
                    visits[other] = ((win_slot - 1 - p) // n + 1
                                     if p < win_slot else 0)
                # 干等期结束时 winner 已转到队首，其后保持原环次序。
                rotated = deque(order)
                while rotated[0] != winner:
                    rotated.rotate(-1)
                log.append(("dry", tuple((f, visits[f]) for f in order),
                            tuple(rotated)))
                for other in order:
                    credit[other] += visits[other] * self._flows[other].quantum
                active = rotated
                started = False
                continue

            picks.append((name, data))
            pending[name].popleft()
            credit[name] -= len(data)
            log.append(("pick", name, len(data)))
            if not pending[name]:
                active.popleft()
                started = False
            # 流仍有报文时留在队首、保持访问，与 send_next 成功路径一致。
        self._pending_log = log
        return picks

    def _replay(self, confirmed):
        """把 _select 记录中前 confirmed 个 pick 的副作用落到真实状态。"""
        picks_left = confirmed
        for event in self._pending_log:
            kind = event[0]
            if kind == "add":
                state = self._flows[event[1]]
                state.credit += state.quantum
                self._started_visit = True
            elif kind == "dry":
                _, visits, order = event
                for name, times in visits:
                    state = self._flows[name]
                    state.credit += times * state.quantum
                self._active = deque(order)
                self._started_visit = False
            elif kind == "rotate":
                self._active.rotate(-1)
                self._started_visit = False
            else:
                _, name, size = event
                state = self._flows[name]
                state.pending.popleft()
                state.credit -= size
                state.queued_bytes -= size
                if not state.pending:
                    self._active.popleft()
                    state.credit = 0
                    self._started_visit = False
                self._refresh_ticket(state)
                picks_left -= 1
                if picks_left == 0:
                    break
        self._pending_log = None


# -----------------------------------------------------------------------
# 带截止时间承诺的共享出口
# -----------------------------------------------------------------------
_MAX_TIMED_FLOWS = 4096
_MAX_DUE_FRAMES = 256


def _is_tick(value):
    """时刻与截止时间只接受非负 int，bool 被显式排除。"""
    return type(value) is int and value >= 0


@dataclass
class _DueFrame:
    payload: bytes
    deadline: int
    size: int


class TimedEgress(Egress):
    """同一本地出口上的普通 DRR 流与带截止时间的控制流。

    普通队列与控制队列共享流名配置但各自维护独立的流内 FIFO，不保证
    跨类顺序。出口一次只占用一条报文，每字节占用一个 tick；控制承诺在
    接收时即被整组验证（Lawler 反向调度），不可行的提交不会改变任何
    状态。
    """

    def __init__(self, quanta, *, flow_limit=65507, frame_limit=65507):
        super().__init__(quanta, flow_limit=flow_limit, frame_limit=frame_limit)
        if len(self._flows) > _MAX_TIMED_FLOWS:
            raise ValueError("TimedEgress supports at most 4096 configured flows")
        # 控制流 FIFO：流名 -> deque[_DueFrame]，仅在该流有积压时入表。
        self._due = {}
        self._due_total = 0
        self._busy_until = 0
        self._last_now = 0
        self._in_callback = False
        self._gated_log = None
        self._visit_owner = None  # 节流 DRR 中未结束访问的属主流（可能不在队首）

    # ------------------------------------------------------------------
    # 入队
    # ------------------------------------------------------------------
    def enqueue(self, flow, payload):
        if self._in_callback:
            raise RuntimeError("TimedEgress is not reentrant")
        super().enqueue(flow, payload)

    def reserve(self, flow, size):
        if self._in_callback:
            raise RuntimeError("TimedEgress is not reentrant")
        return super().reserve(flow, size)

    def enqueue_reserved(self, ticket, payload):
        if self._in_callback:
            raise RuntimeError("TimedEgress is not reentrant")
        super().enqueue_reserved(ticket, payload)

    def cancel_reservation(self, ticket):
        if self._in_callback:
            raise RuntimeError("TimedEgress is not reentrant")
        super().cancel_reservation(ticket)

    def send_next(self, send):
        if self._in_callback:
            raise RuntimeError("TimedEgress is not reentrant")
        return super().send_next(send)

    def send_batch(self, send_many, max_packets):
        if self._in_callback:
            raise RuntimeError("TimedEgress is not reentrant")
        return super().send_batch(send_many, max_packets)

    def enqueue_due(self, flow, payload, deadline, *, now):
        if self._in_callback:
            raise RuntimeError("TimedEgress is not reentrant")
        if not _is_tick(now):
            raise ValueError("now must be a non-negative integer tick")
        # 有效时刻即已观察到：即使后续校验/承诺拒绝，now 也不可再倒退。
        if now < self._last_now:
            raise ValueError("observed now must not move backwards")
        self._last_now = now
        if flow not in self._flows:
            raise KeyError(flow)
        if not isinstance(payload, bytes) or not 1 <= len(payload) <= self._frame_limit:
            raise ValueError("datagram must contain 1 to frame_limit bytes")
        if not _is_tick(deadline):
            raise ValueError("deadline must be a non-negative integer tick")
        if self._due_total >= _MAX_DUE_FRAMES:
            raise QueueFull(flow)
        chain = self._due.get(flow)
        candidate = deque(chain) if chain is not None else deque()
        candidate.append(_DueFrame(payload, deadline, len(payload)))
        chains = {name: deque(q) for name, q in self._due.items()}
        chains[flow] = candidate
        _, threshold = self._lawler_plan(chains)
        if max(now, self._busy_until) > threshold:
            raise DeadlineInfeasible(flow)
        # 承诺可兑现才落库；candidate 是含新帧的临时副本，直接替换旧链。
        self._due[flow] = candidate
        self._due_total += 1

    def cancel_due(self, flow):
        if self._in_callback:
            raise RuntimeError("TimedEgress is not reentrant")
        if flow not in self._flows:
            raise KeyError(flow)
        chain = self._due.pop(flow, None)
        if chain is None:
            return 0
        removed = len(chain)
        self._due_total -= removed
        return removed

    # ------------------------------------------------------------------
    # Lawler 反向调度：链状前序约束下最小化最大延迟 L_max。
    #
    # 每轮在“没有未排后继”的帧（各 FIFO 的当前队尾）中选截止时间最大者
    # 放在当前最后位置，反向构造出的顺序对 L_max 最优。记反向构造中该帧
    # 的（平移后）完成时刻为 c，则整组承诺的最迟允许起点
    # threshold = -L_max = min(d - c)：真实起点 S 可行当且仅当 S <= threshold。
    # chains 不会被修改；返回正向顺序 (flow, frame) 与 threshold。
    # ------------------------------------------------------------------
    @staticmethod
    def _lawler_plan(chains):
        tails = []  # [flow, index]，index 指向该链当前未排部分的队尾
        total = 0
        for flow, chain in chains.items():
            if chain:
                tails.append([flow, len(chain) - 1])
                total += sum(f.size for f in chain)
        if total == 0:
            return [], 0
        reversed_order = []
        remaining = total
        while tails:
            best = 0
            for i in range(1, len(tails)):
                fi, ii = tails[i]
                fb, ib = tails[best]
                if chains[fi][ii].deadline > chains[fb][ib].deadline:
                    best = i
            flow, index = tails.pop(best)
            frame = chains[flow][index]
            # 放在剩余调度的最后位置，其完成时刻恰为 remaining。
            reversed_order.append((flow, frame, remaining))
            remaining -= frame.size
            if index > 0:
                # 同流前件在同一候选位置暴露，保持候选集合语义不变。
                tails.insert(best, [flow, index - 1])
        reversed_order.reverse()
        threshold = min(frame.deadline - completion
                        for _, frame, completion in reversed_order)
        return [(flow, frame) for flow, frame, _ in reversed_order], threshold

    # ------------------------------------------------------------------
    # 事件循环驱动的逐包调度
    # ------------------------------------------------------------------
    def run_one(self, now, send):
        if self._in_callback:
            raise RuntimeError("TimedEgress is not reentrant")
        if not _is_tick(now):
            raise ValueError("now must be a non-negative integer tick")
        if now < self._last_now:
            raise ValueError("observed now must not move backwards")
        self._last_now = now
        if now < self._busy_until or (
                not self._due and not self._active):
            return None

        if self._due:
            plan, threshold = self._lawler_plan(self._due)
            if now > threshold:
                # 叫晚了：整组承诺已无法满足，不偷偷移除任何控制帧。
                raise DeadlineOverrun(now)
            chosen = self._choose_ordinary(now, threshold)
            if chosen is not None:
                flow, payload = chosen
                sent = self._invoke(send, payload)
                if type(sent) is not int or sent != len(payload):
                    raise OSError("egress sink did not accept the whole datagram")
                self._commit_ordinary(flow, payload)
                finish = now + len(payload)
                self._busy_until = finish
                return "ordinary", flow, len(payload), finish
            # 没有合格普通帧：取 Lawler 顺序的第一条（其 L_max 最优，
            # 发走后其余承诺必然仍可完成）。
            flow, frame = plan[0]
            sent = self._invoke(send, frame.payload)
            if type(sent) is not int or sent != frame.size:
                raise OSError("egress sink did not accept the whole datagram")
            chain = self._due[flow]
            assert chain and chain[0] is frame
            chain.popleft()
            self._due_total -= 1
            if not chain:
                del self._due[flow]
            finish = now + frame.size
            self._busy_until = finish
            # 控制帧不推进普通 DRR。
            return "due", flow, frame.size, finish

        # 没有控制积压：普通队首全部合格，逐包顺序必须与无节流 Egress 一致。
        batch = self._select(1)
        if not batch:
            return None
        flow, payload = batch[0]
        sent = self._invoke(send, payload)
        if type(sent) is not int or sent != len(payload):
            raise OSError("egress sink did not accept the whole datagram")
        self._replay(1)
        finish = now + len(payload)
        self._busy_until = finish
        return "ordinary", flow, len(payload), finish

    def _invoke(self, send, payload):
        """回调期间禁止重入；异常原样传播，状态由调用方保持不变。"""
        self._in_callback = True
        try:
            return send(payload)
        finally:
            self._in_callback = False

    # ------------------------------------------------------------------
    # 带控制节流的普通 DRR 选择（影子状态，成功后由 _commit_ordinary 落库）
    # ------------------------------------------------------------------
    def _choose_ordinary(self, now, threshold):
        active = deque(self._active)
        # 影子 pending：仅用于在流清空时把它移出影子活跃队列，真实离队由
        # _commit_ordinary 完成；发送失败时这里的一切都会被丢弃。
        shadow_pending = {name: deque(state.pending)
                          for name, state in self._flows.items()}
        credit = {name: state.credit for name, state in self._flows.items()}
        visit_owner = self._visit_owner
        self._gated_log = []
        while active:
            # 从活跃队列前端找第一个合格流；不合格流不被移动、不加量子。
            chosen = None
            for pos, name in enumerate(active):
                head = shadow_pending[name][0]
                if now + len(head) <= threshold:
                    chosen = (pos, name)
                    break
            if chosen is None:
                self._gated_log = None
                return None
            pos, name = chosen
            state = self._flows[name]
            head = shadow_pending[name][0]
            # 只有它正好是上次成功普通发送后仍有积压的未结束访问，才延续
            # 该访问而不再加量子（按属主流身份判断，与其在队列中的位置无关）。
            if visit_owner != name:
                credit[name] += state.quantum
                self._gated_log.append(("add", name))
            visit_owner = name
            if len(head) <= credit[name]:
                self._gated_log.append(("pick", name, len(head), pos))
                shadow_pending[name].popleft()
                credit[name] -= len(head)
                if not shadow_pending[name]:
                    del active[pos]
                    visit_owner = None  # 流清空，未结束访问随之结束
                return name, head
            # 合格但余额不足：轮转该流并结束其访问，余额保留。
            del active[pos]
            active.append(name)
            self._gated_log.append(("rotate", name, pos))
            visit_owner = None

            eligible = [f for f in active
                        if now + len(shadow_pending[f][0]) <= threshold]
            if not eligible:
                self._gated_log = None
                return None
            need = {}
            for f in eligible:
                q = self._flows[f].quantum
                short = len(self._flows[f].pending[0]) - credit[f]
                need[f] = max(1, (short + q - 1) // q)
            if min(need.values()) == 1:
                continue  # 一轮之内必有流再访问一次即够格，逐次轮转即可。
            # 干等期：所有合格流都还需至少两次加量子访问。合格流构成独立的
            # m 环逐次“移到全队尾”，不合格流不参与加量子且位置不动（锚点）。
            # 在 m 环上，合格流 f 的决定性加量子步为 (v(f)-1)*m + pos_e(f)。
            m = len(eligible)
            pos_e = {f: i for i, f in enumerate(eligible)}
            winner = min(eligible,
                         key=lambda f: (need[f] - 1) * m + pos_e[f])
            win_slot = (need[winner] - 1) * m + pos_e[winner]
            visits = {}
            for f in eligible:
                p = pos_e[f]
                visits[f] = (win_slot - 1 - p) // m + 1 if p < win_slot else 0
            # 决定性步之前每个合格流都被整体轮转至少一圈，因此锚点（不合格
            # 流）全部留在前面，其后按 m 环旋转次序排列合格流，winner 在首。
            rotated = deque(f for f in active if f not in pos_e)
            win_pos = pos_e[winner]
            rotated.extend(eligible[win_pos:] + eligible[:win_pos])
            self._gated_log.append(
                ("dry", tuple((f, visits[f]) for f in eligible), tuple(rotated)))
            for f, times in visits.items():
                credit[f] += times * self._flows[f].quantum
            active = rotated
            visit_owner = None
        self._gated_log = None
        return None

    def _commit_ordinary(self, flow, payload):
        """把 _choose_ordinary 的影子副作用落到真实 DRR 状态。"""
        log = self._gated_log
        self._gated_log = None
        size = len(payload)
        for event in log:
            kind = event[0]
            if kind == "add":
                state = self._flows[event[1]]
                state.credit += state.quantum
                self._started_visit = True
                self._visit_owner = event[1]
            elif kind == "rotate":
                _, name, pos = event
                del self._active[pos]
                self._active.append(name)
                self._started_visit = False
                self._visit_owner = None
            elif kind == "dry":
                _, visits, order = event
                for name, times in visits:
                    state = self._flows[name]
                    state.credit += times * state.quantum
                self._active = deque(order)
                self._started_visit = False
                self._visit_owner = None
            else:
                _, name, picked_size, pos = event
                assert name == flow and picked_size == size
                state = self._flows[name]
                state.pending.popleft()
                state.credit -= picked_size
                state.queued_bytes -= picked_size
                if not state.pending:
                    # 选中流可能不在真实活跃队列队首（其前方有不合格流），
                    # 必须按记录的位置删除，不能固定 popleft。
                    del self._active[pos]
                    state.credit = 0
                    self._started_visit = False
                    self._visit_owner = None
                else:
                    # 流仍有积压：属主流保持为它，下一轮即使前方有不合格流、
                    # 它不在队首，也延续同一访问而不再加量子。
                    self._visit_owner = name
                self._refresh_ticket(state)
