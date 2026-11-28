"""Single-owner weighted deficit round robin for bounded datagram queues.

除逐包的 :meth:`Egress.send_next` 外，出口还支持非阻塞批量出口
:meth:`Egress.send_batch`：内核可以只确认一个批次的前缀，未确认的
尾部不会提前产生任何调度副作用。:meth:`Egress.reserve` 等一组接口允许
生产者提前预留本流下一条报文的字节容量。

调度器是单所有者、不可重入的：回调期间不得再次调用同一出口的入队、
预留或发送接口。确认仅表示本地出口接收了这些数据报，不代表远端收到。
"""

from collections import deque
from dataclasses import dataclass, field


class QueueFull(Exception):
    pass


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
