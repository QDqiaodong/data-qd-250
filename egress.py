"""Single-owner weighted deficit round robin for bounded datagram queues.

除逐包的 :meth:`Egress.send_next` 外，出口还支持非阻塞批量出口
:meth:`Egress.send_batch`：内核可以只确认一个批次的前缀，未确认的
尾部不会提前产生任何调度副作用。:meth:`Egress.reserve` 等一组接口允许
生产者提前预留本流下一条报文的字节容量。

:class:`TimedEgress` 在同一出口上增加两类独立 FIFO：普通流沿用按字节
DRR，控制流在 :meth:`TimedEgress.enqueue_due` 接收时即通过 Lawler
反向调度验证整组截止时间承诺；普通帧只有在不破坏任何控制承诺时才会
被调度。

:class:`DurableEgress` 把同一套逐包 DRR 持久化到本地状态目录：成功返回
的入队、发送与核对在返回前已落盘，进程被强制结束后重开目录即可恢复。
发送结果不明（回调异常、非法返回或进程在回调期间退出）的尝试进入待核对
清单，对应流被隔离，其余流继续按原 DRR 进度发送。

:class:`FragmentReceiver` 与 :class:`FragmentEgress` 是配对的 UDP 消息
分片收发双方：大于路径 UDP 负载的消息按 32 字节对齐切片，接收端只保留
实际收到的字节并通过报告把覆盖区间反馈给发送端，发送端据此在窄路径上
只补发缺口。

调度器是单所有者、不可重入的：回调期间不得再次调用同一出口的入队、
预留或发送接口。确认仅表示本地出口接收了这些数据报，不代表远端收到。
"""

import bisect
import json
import os
import struct
import zlib
from collections import deque
from dataclasses import dataclass, field


class QueueFull(Exception):
    pass


class PublishFull(QueueFull):
    """网关交付侧放不下本次发布；该分片整片未接收，可原样重试。"""


class DeliveryUncertain(Exception):
    """一次发送尝试的结果不明：报文可能已被本地出口接收。

    属性 ``flow`` / ``attempt_id`` 标识待核对的流与尝试编号。该报文留在
    队首且对应流被隔离；调用方查清本地出口记录后用
    :meth:`DurableEgress.settle` 核对，不要盲目重发（可能重复）或直接
    丢弃（可能漏发）。
    """

    def __init__(self, flow, attempt_id):
        super().__init__(
            f"delivery outcome of attempt {attempt_id} on flow {flow!r} is unknown")
        self.flow = flow
        self.attempt_id = attempt_id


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
# 崩溃可恢复的持久化出口
# -----------------------------------------------------------------------
_DURABLE_MAX_FLOWS = 32
_DURABLE_MAX_NAME_BYTES = 64
_DURABLE_MAX_QUANTUM = 65507
_DURABLE_MAX_FLOW_LIMIT = 32768
_DURABLE_MAX_FRAME_LIMIT = 8192
_DURABLE_MAX_MESSAGES = 256
_DURABLE_MAX_ATTEMPT_ID = (1 << 63) - 1
# 日志超过该阈值即压缩为快照；快照（<= 约 1 MiB 留存报文）+ 日志 + 压缩中
# 临时快照始终低于 8 MiB 的目录占用上限。
_DURABLE_JOURNAL_CAP = 4 * 1024 * 1024
_DURABLE_META = "meta"
_DURABLE_META_TMP = "meta.tmp"
_DURABLE_SNAPSHOT = "snapshot"
_DURABLE_SNAPSHOT_TMP = "snapshot.tmp"
_RECORD_HEAD_LIMIT = 1 << 20
_RECORD_PAYLOAD_LIMIT = 1 << 20


def _write_all(fd, data):
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]


def _fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _encode_record(record, payload=b""):
    """二进制帧：头长/报文长 + JSON 头 + 报文 + CRC32（覆盖前面全部字节）。"""
    head = json.dumps(record, separators=(",", ":"), sort_keys=True).encode("utf-8")
    frame = struct.pack(">II", len(head), len(payload)) + head + payload
    return frame + struct.pack(">I", zlib.crc32(frame) & 0xFFFFFFFF)


def _iter_records(data):
    """顺序解析帧序列；尾部残缺（崩溃时写到一半的记录）即停止。"""
    pos = 0
    total = len(data)
    while pos + 12 <= total:
        hlen, plen = struct.unpack_from(">II", data, pos)
        if hlen > _RECORD_HEAD_LIMIT or plen > _RECORD_PAYLOAD_LIMIT:
            break
        end = pos + 12 + hlen + plen
        if end > total:
            break
        crc, = struct.unpack_from(">I", data, end - 4)
        if zlib.crc32(data[pos:end - 4]) & 0xFFFFFFFF != crc:
            break
        try:
            record = json.loads(data[pos + 8:pos + 8 + hlen])
        except ValueError:
            break
        if not isinstance(record, dict):
            break
        yield record, data[pos + 8 + hlen:end - 4]
        pos = end


def _read_file(path):
    with open(path, "rb") as fh:
        return fh.read()


class DurableEgress:
    """把逐包 DRR 队列持久化到本地状态目录的单所有者出口。

    成功返回的入队、发送与核对在返回前已 fsync；进程在修改中途被强制
    结束时，复原后要么看到完整旧结果、要么看到完整新结果。发送回调在
    “本地出口可能已接收但结果未能持久化”时，该次尝试进入待核对清单，
    对应流退出当前 DRR 访问并被隔离（队首不动、后续报文不得越过），
    其余流的相对活跃顺序、余额与未结束访问保持不变。这里的“接收”仍
    只指本地出口完整接收，不承诺 UDP 远端投递。

    目录布局：``meta``（配置，创建时原子写入）、``snapshot``（压缩后的
    全量状态）、``journal-<代>``（其后的逐条操作记录）。同一目录同一
    时间只能有一个活跃所有者，由调用方保证。
    """

    def __init__(self, state_dir, quanta, *, flow_limit=32768, frame_limit=8192):
        clean = self._validate_config(quanta, flow_limit, frame_limit)
        self._dir = os.fspath(state_dir)
        os.makedirs(self._dir, exist_ok=True)
        self._meta_path = os.path.join(self._dir, _DURABLE_META)
        self._snap_path = os.path.join(self._dir, _DURABLE_SNAPSHOT)
        expected = {"v": 1, "quanta": clean,
                    "flow_limit": flow_limit, "frame_limit": frame_limit}
        if os.path.exists(self._meta_path):
            try:
                stored = json.loads(_read_file(self._meta_path))
            except ValueError as exc:
                raise OSError(f"corrupt meta file in state directory {self._dir!r}") from exc
            if stored != expected:
                raise ValueError(
                    "state directory holds a different configuration; "
                    "reopen it with the original quanta and capacity limits")
        else:
            self._write_file_atomic(
                self._meta_path, json.dumps(expected, sort_keys=True).encode("utf-8"))
        self._flow_limit = flow_limit
        self._frame_limit = frame_limit
        # 调度完全复用 Egress 的逐包 DRR（_select/_replay），本类只负责
        # 持久化、崩溃恢复与待核对隔离；pending 中仍是裸报文字节。
        self._sched = Egress(clean, flow_limit=flow_limit, frame_limit=frame_limit)
        self._ids = {name: deque() for name in clean}   # 与 pending 平行的报文编号
        self._uncertain = {}                            # flow -> attempt_id
        self._total_msgs = 0
        self._next_msg_id = 1
        self._next_attempt_id = 1
        self._gen = 0
        self._closed = False
        self._in_callback = False
        if os.path.exists(self._snap_path):
            self._load_snapshot(_read_file(self._snap_path))
        journal_path = self._journal_path(self._gen)
        existed = os.path.exists(journal_path)
        self._jfd = os.open(journal_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND)
        if not existed:
            _fsync_dir(self._dir)
        if existed:
            try:
                self._replay_records(_iter_records(_read_file(journal_path)))
            except Exception:
                os.close(self._jfd)
                raise
        self._journal_bytes = os.fstat(self._jfd).st_size
        self._gc_stray_files()

    # ------------------------------------------------------------------
    # 配置与状态文件
    # ------------------------------------------------------------------
    @staticmethod
    def _validate_config(quanta, flow_limit, frame_limit):
        if (type(flow_limit) is not int or type(frame_limit) is not int
                or not 1 <= frame_limit <= min(flow_limit, _DURABLE_MAX_FRAME_LIMIT)
                or flow_limit > _DURABLE_MAX_FLOW_LIMIT):
            raise ValueError("capacity must satisfy 1 <= frame_limit <= "
                             "min(flow_limit, 8192) and flow_limit <= 32768")
        try:
            items = list(quanta.items())
        except AttributeError:
            raise ValueError("quanta must be a mapping of flow name to quantum") from None
        if not 1 <= len(items) <= _DURABLE_MAX_FLOWS:
            raise ValueError("DurableEgress supports 1 to 32 configured flows")
        clean = {}
        for name, quantum in items:
            if (not isinstance(name, str) or not name
                    or len(name.encode("utf-8")) > _DURABLE_MAX_NAME_BYTES):
                raise ValueError("flow names must be non-empty strings of at most "
                                 "64 UTF-8 bytes")
            if type(quantum) is not int or not 1 <= quantum <= _DURABLE_MAX_QUANTUM:
                raise ValueError("each quantum must be an integer in 1..65507")
            clean[name] = quantum
        return clean

    def _journal_path(self, gen):
        return os.path.join(self._dir, f"journal-{gen}")

    def _write_file_atomic(self, path, data):
        tmp = path + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
        try:
            _write_all(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.rename(tmp, path)
        _fsync_dir(self._dir)

    def _gc_stray_files(self):
        keep = {_DURABLE_META, _DURABLE_SNAPSHOT,
                os.path.basename(self._journal_path(self._gen))}
        for name in os.listdir(self._dir):
            if name in keep:
                continue
            if name.startswith("journal-") or name in (_DURABLE_META_TMP,
                                                      _DURABLE_SNAPSHOT_TMP):
                try:
                    os.unlink(os.path.join(self._dir, name))
                except OSError:
                    pass

    # ------------------------------------------------------------------
    # 日志与快照
    # ------------------------------------------------------------------
    def _append_record(self, record, payload=b""):
        data = _encode_record(record, payload)
        _write_all(self._jfd, data)
        os.fsync(self._jfd)
        self._journal_bytes += len(data)

    def _maybe_compact(self):
        if self._journal_bytes > _DURABLE_JOURNAL_CAP:
            self._compact()

    def _compact(self):
        gen = self._gen + 1
        self._write_file_atomic(self._snap_path, self._serialize_snapshot(gen))
        os.close(self._jfd)
        new_path = self._journal_path(gen)
        fd = os.open(new_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
        os.fsync(fd)
        _fsync_dir(self._dir)
        old_path = self._journal_path(self._gen)
        self._jfd = fd
        self._gen = gen
        self._journal_bytes = 0
        try:
            os.unlink(old_path)
        except FileNotFoundError:
            pass
        _fsync_dir(self._dir)

    def _serialize_snapshot(self, gen):
        flows = {}
        for name, ids in self._ids.items():
            if ids:
                pending = self._sched._flows[name].pending
                flows[name] = [[mid, len(data)] for mid, data in zip(ids, pending)]
        header = {"t": "snap", "v": 1, "gen": gen,
                  "next_msg": self._next_msg_id,
                  "next_attempt": self._next_attempt_id,
                  "drr": self._drr_state(),
                  "uncertain": dict(self._uncertain),
                  "flows": flows}
        parts = [_encode_record(header)]
        for name, entries in flows.items():
            for (mid, size), data in zip(entries, self._sched._flows[name].pending):
                parts.append(_encode_record(
                    {"t": "msg", "m": mid, "f": name, "z": size}, data))
        return b"".join(parts)

    def _load_snapshot(self, data):
        header = None
        payloads = {}
        for record, payload in _iter_records(data):
            rtype = record.get("t")
            if rtype == "snap":
                if header is not None:
                    raise OSError("corrupt snapshot: duplicate header")
                header = record
            elif rtype == "msg":
                mid = self._rec_int(record, "m")
                if mid in payloads:
                    raise OSError("corrupt snapshot: duplicate message")
                payloads[mid] = payload
            else:
                raise OSError("corrupt snapshot: unexpected record")
        if header is None:
            raise OSError("corrupt snapshot: missing header")
        gen = self._rec_int(header, "gen")
        next_msg = self._rec_int(header, "next_msg")
        next_attempt = self._rec_int(header, "next_attempt")
        flows = header.get("flows")
        uncertain = header.get("uncertain")
        if not isinstance(flows, dict) or not isinstance(uncertain, dict):
            raise OSError("corrupt snapshot header")
        for name, entries in flows.items():
            state = self._sched._flows.get(name)
            if state is None or not isinstance(entries, list):
                raise OSError("corrupt snapshot: unknown flow")
            for entry in entries:
                if not isinstance(entry, list) or len(entry) != 2:
                    raise OSError("corrupt snapshot: bad message entry")
                mid, size = entry
                if type(mid) is not int or type(size) is not int:
                    raise OSError("corrupt snapshot: bad message entry")
                payload = payloads.get(mid)
                if payload is None or len(payload) != size:
                    raise OSError("corrupt snapshot: message payload missing")
                state.pending.append(payload)
                state.queued_bytes += size
                self._ids[name].append(mid)
                self._total_msgs += 1
        for name, aid in uncertain.items():
            if name not in self._sched._flows or type(aid) is not int:
                raise OSError("corrupt snapshot: bad uncertain entry")
        self._uncertain = dict(uncertain)
        self._gen = gen
        self._next_msg_id = next_msg
        self._next_attempt_id = next_attempt
        self._apply_drr(header.get("drr"))

    def _replay_records(self, records):
        """逐条重放日志。BEGIN 的决议（VOID/COMMIT）若存在必然紧随其后；
        否则该尝试结果不明，在此刻隔离对应流——与崩溃前的内存行为一致。"""
        pending = None  # (attempt_id, flow, msg_id)
        for record, payload in records:
            rtype = record.get("t")
            if pending is not None:
                aid, flow, mid = pending
                if rtype == "v" and record.get("a") == aid:
                    pending = None
                    continue
                if rtype == "c" and record.get("a") == aid:
                    self._replay_commit(flow, mid, record.get("d"))
                    pending = None
                    continue
                self._isolate_flow(flow)
                self._uncertain[flow] = aid
                pending = None
            if rtype == "e":
                self._replay_enqueue(record, payload)
            elif rtype == "b":
                aid = self._rec_int(record, "a")
                flow = record.get("f")
                mid = self._rec_int(record, "m")
                if flow not in self._sched._flows:
                    raise OSError("corrupt journal: unknown flow")
                pending = (aid, flow, mid)
                if aid >= self._next_attempt_id:
                    self._next_attempt_id = aid + 1
            elif rtype == "s":
                self._replay_settle(record)
            elif rtype in ("v", "c"):
                raise OSError("corrupt journal: resolution without matching begin")
            else:
                raise OSError(f"corrupt journal: unknown record type {rtype!r}")
        if pending is not None:
            aid, flow, mid = pending
            self._isolate_flow(flow)
            self._uncertain[flow] = aid

    def _replay_enqueue(self, record, payload):
        flow = record.get("f")
        state = self._sched._flows.get(flow)
        if state is None:
            raise OSError("corrupt journal: unknown flow")
        mid = self._rec_int(record, "m")
        size = self._rec_int(record, "z")
        if len(payload) != size:
            raise OSError("corrupt journal: payload size mismatch")
        state.pending.append(payload)
        state.queued_bytes += size
        self._ids[flow].append(mid)
        self._total_msgs += 1
        if mid >= self._next_msg_id:
            self._next_msg_id = mid + 1
        self._apply_drr(record.get("d"))

    def _replay_commit(self, flow, mid, drr):
        state = self._sched._flows[flow]
        if not self._ids[flow] or self._ids[flow][0] != mid:
            raise OSError("corrupt journal: commit does not match head message")
        size = len(state.pending[0])
        state.pending.popleft()
        state.queued_bytes -= size
        self._ids[flow].popleft()
        self._total_msgs -= 1
        self._apply_drr(drr)

    def _replay_settle(self, record):
        aid = self._rec_int(record, "a")
        ok = record.get("ok")
        if ok not in (0, 1):
            raise OSError("corrupt journal: bad settle flag")
        flow = None
        for name, known in self._uncertain.items():
            if known == aid:
                flow = name
                break
        if flow is None:
            raise OSError("corrupt journal: settle of unknown attempt")
        del self._uncertain[flow]
        if ok:
            state = self._sched._flows[flow]
            size = len(state.pending[0])
            state.pending.popleft()
            state.queued_bytes -= size
            self._ids[flow].popleft()
            self._total_msgs -= 1
        self._apply_drr(record.get("d"))

    @staticmethod
    def _rec_int(record, key):
        value = record.get(key)
        if type(value) is not int:
            raise OSError(f"corrupt record: field {key!r} is not an integer")
        return value

    # ------------------------------------------------------------------
    # DRR 状态快照（每条改变调度的记录都携带事后状态，恢复时直接套用）
    # ------------------------------------------------------------------
    def _drr_state(self):
        return {"a": list(self._sched._active),
                "s": 1 if self._sched._started_visit else 0,
                "c": {name: state.credit for name, state in self._sched._flows.items()
                      if state.credit}}

    def _apply_drr(self, drr):
        if not isinstance(drr, dict):
            raise OSError("corrupt state: missing DRR snapshot")
        active = drr.get("a")
        started = drr.get("s")
        credits = drr.get("c")
        if (not isinstance(active, list) or started not in (0, 1)
                or not isinstance(credits, dict)):
            raise OSError("corrupt state: bad DRR snapshot")
        if (len(set(active)) != len(active)
                or any(name not in self._sched._flows for name in active)):
            raise OSError("corrupt state: bad active list")
        self._sched._active = deque(active)
        self._sched._started_visit = bool(started)
        for name, state in self._sched._flows.items():
            credit = credits.get(name, 0)
            if type(credit) is not int:
                raise OSError("corrupt state: bad credit")
            state.credit = credit

    def _isolate_flow(self, flow):
        """结果不明：该流退出当前 DRR 访问，其余流的顺序、余额与未结束
        访问保持不变；候选选择产生的普通 DRR 进度一律不提交。"""
        sched = self._sched
        if sched._active and sched._active[0] == flow:
            sched._started_visit = False
        try:
            sched._active.remove(flow)
        except ValueError:
            pass
        sched._flows[flow].credit = 0

    # ------------------------------------------------------------------
    # 公共入口
    # ------------------------------------------------------------------
    def _check_open(self):
        if self._closed:
            raise ValueError("DurableEgress is closed")

    def _check_reentrant(self):
        if self._in_callback:
            raise RuntimeError("DurableEgress is not reentrant")

    def queued_bytes(self, flow):
        self._check_open()
        return self._sched._flows[flow].queued_bytes

    def uncertain(self):
        """当前待核对清单的独立副本：{flow: attempt_id}。"""
        self._check_open()
        return dict(self._uncertain)

    def enqueue(self, flow, payload):
        self._check_open()
        self._check_reentrant()
        state = self._sched._flows[flow]
        if not isinstance(payload, bytes) or not 1 <= len(payload) <= self._frame_limit:
            raise ValueError("datagram must contain 1 to frame_limit bytes")
        if state.queued_bytes + len(payload) > self._flow_limit:
            raise QueueFull(flow)
        if self._total_msgs >= _DURABLE_MAX_MESSAGES:
            raise QueueFull(flow)
        msg_id = self._next_msg_id
        drr = self._drr_state()
        becomes_active = not state.pending
        if becomes_active:
            drr["a"].append(flow)
        self._append_record(
            {"t": "e", "f": flow, "m": msg_id, "z": len(payload), "d": drr}, payload)
        self._next_msg_id = msg_id + 1
        state.pending.append(payload)
        state.queued_bytes += len(payload)
        self._ids[flow].append(msg_id)
        self._total_msgs += 1
        if becomes_active:
            self._sched._active.append(flow)
        self._maybe_compact()

    def send_next(self, send):
        """按逐包 DRR 选一条可发送流的队首，至多回调一次
        send(flow, attempt_id, payload)；无可发报文返回 None。"""
        self._check_open()
        self._check_reentrant()
        batch = self._sched._select(1)
        if not batch:
            return None
        flow, payload = batch[0]
        if self._next_attempt_id > _DURABLE_MAX_ATTEMPT_ID:
            raise OverflowError("attempt id space exhausted")
        attempt_id = self._next_attempt_id
        msg_id = self._ids[flow][0]
        # BEGIN 必须先于回调落盘：此后进程中断，该尝试必然出现在待核对清单。
        self._append_record({"t": "b", "a": attempt_id, "f": flow, "m": msg_id})
        self._next_attempt_id = attempt_id + 1
        self._in_callback = True
        try:
            sent = send(flow, attempt_id, payload)
        except BlockingIOError:
            # 回调保证一个字节都未被接收：记下 VOID 后原样传播，状态不变。
            try:
                self._append_record({"t": "v", "a": attempt_id})
            except OSError:
                pass
            raise
        except Exception as exc:
            self._isolate_flow(flow)
            self._uncertain[flow] = attempt_id
            raise DeliveryUncertain(flow, attempt_id) from exc
        except BaseException:
            self._isolate_flow(flow)
            self._uncertain[flow] = attempt_id
            raise
        finally:
            self._in_callback = False
        if type(sent) is not int or sent != len(payload):
            self._isolate_flow(flow)
            self._uncertain[flow] = attempt_id
            raise DeliveryUncertain(flow, attempt_id)
        self._commit_send(flow, attempt_id, payload)
        return flow, sent

    def _commit_send(self, flow, attempt_id, payload):
        saved_drr = self._drr_state()
        state = self._sched._flows[flow]
        self._sched._replay(1)
        msg_id = self._ids[flow].popleft()
        self._total_msgs -= 1
        try:
            self._append_record({"t": "c", "a": attempt_id, "d": self._drr_state()})
        except OSError:
            # 确认无法落盘则结果同样不明：回滚内存提交并隔离该流。
            state.pending.appendleft(payload)
            state.queued_bytes += len(payload)
            self._ids[flow].appendleft(msg_id)
            self._total_msgs += 1
            self._apply_drr(saved_drr)
            self._isolate_flow(flow)
            self._uncertain[flow] = attempt_id
            raise DeliveryUncertain(flow, attempt_id) from None
        self._maybe_compact()

    def settle(self, flow, attempt_id, *, accepted):
        """按本地出口记录核对一次结果不明的尝试；不会调用出口。"""
        self._check_open()
        self._check_reentrant()
        state = self._sched._flows[flow]
        if type(accepted) is not bool:
            raise ValueError("accepted must be a strict bool")
        if type(attempt_id) is not int or self._uncertain.get(flow) != attempt_id:
            raise ValueError("attempt id is not pending settlement on this flow")
        rejoin = len(state.pending) > (1 if accepted else 0)
        drr = self._drr_state()
        if rejoin:
            drr["a"].append(flow)
        self._append_record(
            {"t": "s", "a": attempt_id, "ok": 1 if accepted else 0, "d": drr})
        del self._uncertain[flow]
        if accepted:
            size = len(state.pending[0])
            state.pending.popleft()
            state.queued_bytes -= size
            self._ids[flow].popleft()
            self._total_msgs -= 1
        if rejoin:
            # 解除隔离：以零余额加入当前活跃队列尾，不重算其他流的进度。
            state.credit = 0
            self._sched._active.append(flow)
        self._maybe_compact()

    def close(self):
        if getattr(self, "_closed", True):
            return
        self._closed = True
        os.close(self._jfd)

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.close()
        return False

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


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



# -----------------------------------------------------------------------
# UDP 消息分片：配对的接收端 FragmentReceiver 与发送端 FragmentEgress
# -----------------------------------------------------------------------
_FRAG_HEADER = struct.Struct("!HIII")
FRAG_HEADER_SIZE = _FRAG_HEADER.size          # 14 字节
FRAG_MAX_DATAGRAM = 1232
FRAG_ALIGN = 32
FRAG_MAX_FLOWS = 256
FRAG_MAX_MESSAGE = 262144
FRAG_MAX_SEQ = (1 << 32) - 1
FRAG_MAX_RANGES = 4096
_FRAG_EGRESS_MAX_MESSAGES = 4
_FRAG_EGRESS_BYTES_CAP = 8 * 1024 * 1024


def _strict_int(value):
    """分片接口的整数入口一律拒绝 bool。"""
    return type(value) is int


def _merge_ranges(ranges):
    """把 (start, end) 区间序列合并为按偏移排列、相接即合并的元组列表。"""
    ordered = sorted(ranges)
    merged = []
    for start, end in ordered:
        if merged and start <= merged[-1][1]:
            if end > merged[-1][1]:
                merged[-1] = (merged[-1][0], end)
        else:
            merged.append((start, end))
    return merged


def pack_fragment(flow, seq, total, offset, content):
    """按线上格式 !HIII 编码一个分片，供示例与测试独立解码时对照。"""
    return _FRAG_HEADER.pack(flow, seq, total, offset) + content


def decode_fragment(datagram):
    """解析一个 UDP 负载为 (flow, seq, total, offset, content)。"""
    flow, seq, total, offset = _FRAG_HEADER.unpack_from(datagram)
    return flow, seq, total, offset, datagram[FRAG_HEADER_SIZE:]


class _RecvMessage:
    """接收端单条未完成消息的保留状态。

    pieces 按起始偏移升序维护，每项为 ``(start, end, payload)``，payload
    恰好覆盖 [start, end)。冲突分片在写入前整片拒绝，因此同位置只会有
    一种值；配合 :meth:`FragmentReceiver.receive` 的邻居检查，分片到达
    与报告合并都只与常数个邻居相关，不随已到分片数平方增长。
    """

    __slots__ = ("total", "pieces", "starts", "retained")

    def __init__(self, total):
        self.total = total
        self.pieces = []
        self.starts = []
        self.retained = 0


class FragmentReceiver:
    """分片消息接收端：每流只保留当前期望序号的一条未完成消息。

    分片可乱序、可重复，也可以用不同切分方式重到；同一字节位置出现
    不同内容时整片拒绝（:class:`ValueError`），同值重叠只计一次。
    超出 ``receive_budget`` 的分片抛 :class:`QueueFull` 且整片拒绝，
    包括会恰好补齐消息但超预算的情形。消息首次补齐时由 :meth:`receive`
    交付一次；已交付序号的合法旧分片一律返回 ``None``。
    """

    def __init__(self, flows, *, receive_budget=1048576):
        try:
            flow_set = set(flows)
        except TypeError:
            raise ValueError("flows must be an iterable of flow numbers") from None
        if not 1 <= len(flow_set) <= FRAG_MAX_FLOWS:
            raise ValueError("FragmentReceiver supports 1 to 256 flows")
        for flow in flow_set:
            if not _strict_int(flow) or not 1 <= flow <= 65535:
                raise ValueError("flow numbers must be ints in 1..65535")
        if not _strict_int(receive_budget) or not 1 <= receive_budget <= 1048576:
            raise ValueError("receive_budget must be an int in 1..1048576")
        self._flows = flow_set
        self._budget = receive_budget
        self._retained_bytes = 0
        self._expected = {flow: 1 for flow in flow_set}
        self._pending = {}      # flow -> _RecvMessage

    # ------------------------------------------------------------------
    def receive(self, datagram):
        if not isinstance(datagram, (bytes, bytearray, memoryview)):
            raise ValueError("datagram must be a bytes-like object")
        if len(datagram) > FRAG_MAX_DATAGRAM or len(datagram) <= FRAG_HEADER_SIZE:
            raise ValueError("malformed fragment datagram")
        try:
            flow, seq, total, offset = _FRAG_HEADER.unpack_from(datagram)
        except struct.error as exc:
            raise ValueError("malformed fragment datagram") from exc
        content = datagram[FRAG_HEADER_SIZE:]
        if not isinstance(content, bytes):
            content = bytes(content)
        end = offset + len(content)

        if flow not in self._flows:
            raise KeyError(flow)
        if not (_strict_int(seq) and _strict_int(total) and _strict_int(offset)):
            raise ValueError("fragment header fields must be plain integers")
        if not 1 <= seq <= FRAG_MAX_SEQ:
            raise ValueError("invalid message sequence number")
        if not 1 <= total <= FRAG_MAX_MESSAGE:
            raise ValueError("invalid declared message length")
        if offset % FRAG_ALIGN or not 0 <= offset < total:
            raise ValueError("fragment offset must be 32-aligned and inside the message")
        if end > total:
            raise ValueError("fragment content must stay within the declared message")
        if end != total and end % FRAG_ALIGN:
            raise ValueError("non-final fragment end must be 32-aligned")

        expected = self._expected[flow]
        if seq < expected:
            # 已交付序号的合法旧分片：静默忽略，不改变任何进度。
            return None
        if seq > expected:
            raise ValueError("sequence number is ahead of the expected one")

        partial = self._pending.get(flow)
        if partial is None:
            partial = _RecvMessage(total)
        elif partial.total != total:
            raise ValueError("conflicting total length for the same pending message")

        # pieces 按起始偏移升序且同值重叠已被此前的检查保证，因此新片只需
        # 与插入位置左右两侧可能重叠的邻居核对；其余分片要么完全在左侧
        # （end <= offset），要么起始偏移已在新片之后，逐次向左/向右检查
        # 即可，避免对全部已保留分片做平方级扫描。
        pos = bisect.bisect_left(partial.starts, offset)
        check = pos - 1
        while check >= 0:
            piece_start, piece_end, piece = partial.pieces[check]
            if piece_end <= offset:
                break
            if piece[offset - piece_start:piece_end - piece_start] != content[:piece_end - offset]:
                raise ValueError("overlapping fragment carries conflicting bytes")
            check -= 1
        check = pos
        while check < len(partial.pieces):
            piece_start, piece_end, piece = partial.pieces[check]
            if piece_start >= end:
                break
            overlap = end - piece_start if piece_end > end else piece_end - piece_start
            if piece[:overlap] != content[piece_start - offset:piece_start - offset + overlap]:
                raise ValueError("overlapping fragment carries conflicting bytes")
            check += 1

        # 新片与已保留区间的并集长度即 retained + 新增字节。先把新区间按
        # 起始偏移插入有序序列，再线性扫描求并集；此时还没有真正写入，
        # 任何拒绝都不改变接收状态。
        staged = (partial.pieces[:pos]
                  + [(offset, end, content)]
                  + partial.pieces[pos:])
        union = 0
        merge_start = merge_end = -1
        for piece_start, piece_end, _ in staged:
            if merge_start < 0:
                merge_start, merge_end = piece_start, piece_end
            elif piece_start > merge_end:
                union += merge_end - merge_start
                merge_start, merge_end = piece_start, piece_end
            elif piece_end > merge_end:
                merge_end = piece_end
        if merge_start >= 0:
            union += merge_end - merge_start
        added = union - partial.retained
        if added <= 0:
            # 完全同值重叠：无新字节，直接忽略。
            return None
        if self._retained_bytes + added > self._budget:
            raise QueueFull(flow)

        partial.pieces = staged
        partial.starts.insert(pos, offset)
        partial.retained += added
        self._retained_bytes += added
        self._pending[flow] = partial
        if partial.retained == total and partial.pieces[0][0] == 0 \
                and partial.pieces[-1][1] == total:
            return self._deliver(flow, partial)
        return None

    def _deliver(self, flow, partial):
        message = bytearray(partial.total)
        for start, stop, piece in partial.pieces:
            message[start:stop] = piece
        self._retained_bytes -= partial.retained
        del self._pending[flow]
        delivered_seq = self._expected[flow]
        self._expected[flow] = delivered_seq + 1
        return flow, delivered_seq, bytes(message)

    # ------------------------------------------------------------------
    def report(self, flow, seq):
        if flow not in self._flows:
            raise KeyError(flow)
        if not _strict_int(seq) or not 1 <= seq <= FRAG_MAX_SEQ:
            raise ValueError("invalid message sequence number")
        expected = self._expected[flow]
        if seq < expected:
            # 即使先前的完成报告丢失，已交付序号仍可重复查询。
            return True, ()
        if seq > expected:
            raise ValueError("sequence number is ahead of the expected one")
        partial = self._pending.get(flow)
        if partial is None:
            return False, ()
        ranges = tuple(_merge_ranges(
            [(start, stop) for start, stop, _ in partial.pieces]))
        return False, ranges


class _FragMessage:
    """发送端单条消息的留存内容、累计报告覆盖与当前补发轮游标。"""

    __slots__ = ("flow", "seq", "payload", "total", "covered", "cursor")

    def __init__(self, flow, seq, payload):
        self.flow = flow
        self.seq = seq
        self.payload = payload
        self.total = len(payload)
        self.covered = []          # 合并后的已报告覆盖区间
        self.cursor = 0            # 当前补发轮已成功交给本地出口的偏移上界


class _FragFlow:
    __slots__ = ("quantum", "limit", "queue", "next_seq", "credit")

    def __init__(self, quantum, limit):
        self.quantum = quantum
        self.limit = limit
        self.queue = deque()       # _FragMessage
        self.next_seq = 1
        self.credit = 0


class FragmentEgress:
    """分片消息发送端：逐包 DRR 共享 UDP 出口，按接收报告只补发缺口。

    每条消息入队获得本流递增序号（不回绕，耗尽报 :class:`OverflowError`），
    同流最多留存 4 条、整实例最多 8 MiB 内容，满时报 :class:`QueueFull`，
    容量拒绝不消耗序号。:meth:`feedback` 提交配对接收端的报告：未完成
    报告只增覆盖并以累计覆盖重启一轮补发，完成报告才移除队首、释放容量
    并让下一条消息取得发送资格。:meth:`send_next` 沿逐包 DRR 发送当前轮
    尚未成功、且未被报告覆盖的字节；一次本地发送成功只说明本地出口接收
    了该 UDP 负载，不代表接收端拿到。
    """

    def __init__(self, quanta, packet_limits):
        if not isinstance(quanta, dict) or not isinstance(packet_limits, dict):
            raise ValueError("quanta and packet_limits must be mappings")
        if not quanta or set(quanta) != set(packet_limits):
            raise ValueError("quanta and packet_limits must share the same flows")
        self._flows = {}
        for flow, quantum in quanta.items():
            if not _strict_int(flow) or not 1 <= flow <= 65535:
                raise ValueError("flow numbers must be ints in 1..65535")
            if not _strict_int(quantum) or not 1 <= quantum <= 65507:
                raise ValueError("each quantum must be an int in 1..65507")
            limit = packet_limits[flow]
            if not _strict_int(limit) or not 46 <= limit <= FRAG_MAX_DATAGRAM:
                raise ValueError("packet limits must be ints in 46..1232")
            self._flows[flow] = _FragFlow(quantum, limit)
        self._active = deque()
        self._visit_open = False
        self._total_bytes = 0
        self._in_callback = False

    # ------------------------------------------------------------------
    def _guard(self):
        if self._in_callback:
            raise RuntimeError("FragmentEgress is not reentrant")

    def enqueue(self, flow, message):
        self._guard()
        state = self._flows[flow]
        if not isinstance(message, bytes) or not 1 <= len(message) <= FRAG_MAX_MESSAGE:
            raise ValueError("message must be 1..262144 bytes")
        if len(state.queue) >= _FRAG_EGRESS_MAX_MESSAGES:
            raise QueueFull(flow)
        if self._total_bytes + len(message) > _FRAG_EGRESS_BYTES_CAP:
            raise QueueFull(flow)
        if state.next_seq > FRAG_MAX_SEQ:
            raise OverflowError("per-flow sequence space exhausted")
        seq = state.next_seq
        state.next_seq += 1
        state.queue.append(_FragMessage(flow, seq, message))
        self._total_bytes += len(message)
        if len(state.queue) == 1:
            self._active.append(flow)
        return seq

    def set_packet_limit(self, flow, limit):
        self._guard()
        if flow not in self._flows:
            raise KeyError(flow)
        if not _strict_int(limit) or not 46 <= limit <= FRAG_MAX_DATAGRAM:
            raise ValueError("packet limit must be an int in 46..1232")
        # 只改约束：不重启补发轮次，也不动 DRR 余额与活跃次序。
        self._flows[flow].limit = limit
        return None

    # ------------------------------------------------------------------
    def feedback(self, flow, seq, report):
        self._guard()
        if flow not in self._flows:
            raise KeyError(flow)
        state = self._flows[flow]
        if not _strict_int(seq) or not 1 <= seq <= FRAG_MAX_SEQ:
            raise ValueError("invalid message sequence number")
        complete, ranges = self._validate_report_shape(report)
        if seq > state.next_seq - 1:
            raise ValueError("report targets a sequence number that was never allocated")
        head = state.queue[0] if state.queue else None
        if head is None or seq < head.seq:
            # 已完成移除的序号：迟到报告不产生动作。
            return None
        if seq > head.seq:
            raise ValueError("report does not target the current head message")
        self._validate_ranges_against(head, complete, ranges)
        if complete:
            self._remove_head(flow, state)
            return None
        # 未完成报告：只增覆盖，较旧报告无法抹去较新的覆盖。
        head.covered = _merge_ranges(head.covered + list(ranges))
        # 以累计覆盖重新开始一轮补发：游标归零，DRR 位置与余额保持不变。
        head.cursor = 0
        if flow not in self._active:
            state.credit = 0
            self._active.append(flow)
        return None

    def _remove_head(self, flow, state):
        head = state.queue.popleft()
        self._total_bytes -= head.total
        state.credit = 0
        try:
            pos = list(self._active).index(flow)
        except ValueError:
            pos = -1
        if pos == 0:
            self._active.popleft()
            self._visit_open = False
        elif pos > 0:
            del self._active[pos]
        if state.queue:
            # 下一条消息取得发送资格：以零余额加入当前活跃队列尾。
            self._active.append(flow)

    @staticmethod
    def _validate_report_shape(report):
        if not isinstance(report, tuple) or len(report) != 2:
            raise ValueError("report must be a (complete, ranges) tuple")
        complete, ranges = report
        if not isinstance(complete, bool):
            raise ValueError("report complete flag must be a strict bool")
        if not isinstance(ranges, tuple) or len(ranges) > FRAG_MAX_RANGES:
            raise ValueError("report ranges must be a tuple of at most 4096 entries")
        previous_end = 0
        for index, item in enumerate(ranges):
            if not isinstance(item, tuple) or len(item) != 2:
                raise ValueError("each report range must be a (start, end) tuple")
            start, end = item
            if not (_strict_int(start) and _strict_int(end)) or not 0 <= start < end:
                raise ValueError("report ranges must be non-empty non-negative integer ranges")
            if index and start <= previous_end:
                raise ValueError("report ranges must be ordered, disjoint and merged")
            previous_end = end
        return complete, ranges

    @staticmethod
    def _validate_ranges_against(head, complete, ranges):
        total = head.total
        if complete:
            if ranges:
                raise ValueError("a complete report must carry empty ranges")
            return
        for start, end in ranges:
            if start >= total or end > total:
                raise ValueError("report range lies outside the message")
            if start % FRAG_ALIGN:
                raise ValueError("report range starts must be 32-aligned")
            if end != total and end % FRAG_ALIGN:
                raise ValueError("report range ends must be 32-aligned except the message tail")
        if sum(end - start for start, end in ranges) >= total:
            raise ValueError("incomplete report must leave at least one byte missing")

    # ------------------------------------------------------------------
    def send_next(self, send):
        self._guard()
        if not callable(send):
            raise ValueError("send must be callable")
        while self._active:
            flow = self._active[0]
            state = self._flows[flow]
            head = state.queue[0]
            if not self._visit_open:
                state.credit += state.quantum
                self._visit_open = True
            fragment, offset, length = self._next_fragment(head, state.limit)
            if fragment is None:
                # 本轮发完或已被报告覆盖至无可发字节：结束本流访问。
                self._active.popleft()
                self._visit_open = False
                state.credit = 0
                continue
            cost = len(fragment)
            if cost > state.credit:
                self._handle_shortfall(flow)
                continue
            self._in_callback = True
            try:
                sent = send(fragment)
            finally:
                self._in_callback = False
            if not _strict_int(sent) or sent != cost:
                raise OSError("egress sink did not accept the whole datagram")
            state.credit -= cost
            head.cursor = offset + length
            if head.cursor >= head.total:
                # 本轮全部缺口已交给本地出口：等待下一份报告再激活。
                self._active.popleft()
                self._visit_open = False
                state.credit = 0
            return flow, head.seq, cost
        return None

    def _handle_shortfall(self, flow):
        """队首分片超出余额：复用 Egress 的 DRR 干等期推算，避免空转。"""
        state = self._flows[flow]
        need = {}
        for other in self._active:
            other_state = self._flows[other]
            other_head = other_state.queue[0]
            other_cost = self._peek_cost(other_head, other_state.limit)
            short = other_cost - other_state.credit
            need[other] = (short + other_state.quantum - 1) // other_state.quantum
        order = list(self._active)
        n = len(order)
        if min(need.values()) == 1:
            # 有流再访问一次即够格：普通轮转，一轮之内必到它。
            self._active.rotate(-1)
            self._visit_open = False
            return
        # 真干等期：所有活跃流都还需至少两次加量子访问。
        pos = [n - 1] + list(range(n - 1))
        winner = order[0]
        win_slot = pos[0] + (need[winner] - 1) * n
        for i in range(1, n):
            other = order[i]
            slot = pos[i] + (need[other] - 1) * n
            if slot < win_slot:
                win_slot = slot
                winner = other
        visits = {}
        for i, other in enumerate(order):
            p = pos[i]
            visits[other] = ((win_slot - 1 - p) // n + 1) if p < win_slot else 0
        rotated = deque(order)
        while rotated[0] != winner:
            rotated.rotate(-1)
        for other in order:
            self._flows[other].credit += visits[other] * self._flows[other].quantum
        self._active = rotated
        self._visit_open = False

    @staticmethod
    def _skip_covered(head, offset):
        """偏移落入已报告覆盖区间时跳到区间末尾。"""
        for start, end in head.covered:
            if start <= offset < end:
                return end
        return offset

    def _peek_cost(self, head, limit):
        fragment, _, _ = self._next_fragment(head, limit)
        return len(fragment) if fragment is not None else 0

    def _next_fragment(self, head, limit):
        """取当前缺口内符合对齐与包长约束的最长前缀，不跨越已报告区间。

        返回 ``(datagram, offset, length)``；本轮无可发字节时返回
        ``(None, 0, 0)``。
        """
        offset = self._skip_covered(head, head.cursor)
        if offset >= head.total:
            return None, 0, 0
        gap_end = head.total
        for start, _end in head.covered:
            if offset < start:
                gap_end = start
                break
        max_payload = limit - FRAG_HEADER_SIZE
        length = min(max_payload, gap_end - offset)
        if offset + length != head.total:
            length -= length % FRAG_ALIGN
            if length <= 0:
                return None, 0, 0
        datagram = _FRAG_HEADER.pack(
            head.flow, head.seq, head.total, offset) + head.payload[offset:offset + length]
        return datagram, offset, length


# -----------------------------------------------------------------------
# 遥测接收网关：分片重组、发布、回放窗口与逐订阅确认
# -----------------------------------------------------------------------
_TGW_MAX_SUBSCRIPTIONS = 64
_TGW_MAX_HANDLE = (1 << 63) - 1


class _Publication:
    """一条已在网关发布的完整消息在交付侧的保留记录。"""

    __slots__ = ("pid", "flow", "seq", "message", "size", "subs", "in_window")

    def __init__(self, pid, flow, seq, message, subs, in_window):
        self.pid = pid
        self.flow = flow
        self.seq = seq
        self.message = message
        self.size = len(message)
        self.subs = subs              # 尚持有该发布的订阅数
        self.in_window = in_window


class _Subscription:
    """一个订阅：固定流集合、按 publication_id 升序的待确认队列。"""

    __slots__ = ("handle", "flows", "pending")

    def __init__(self, handle, flows):
        self.handle = handle
        self.flows = flows
        self.pending = deque()        # publication_id，升序


class TelemetryGateway:
    """接收分片遥测、发布完整消息，并把正文交给本地订阅者与回放窗口。

    接收侧沿用 :class:`FragmentReceiver` 的流号、线格式、每流序号与分片
    语义；分片预算 ``receive_budget`` 的范围与计数口径不变。只有一条消息
    补齐（末片到达）时才会检查交付侧容量：``delivery_budget`` 限制实际
    保留的正文总字节，``delivery_slots`` 限制实际保留的发布条数，
    ``replay_limit`` 限制回放窗口内的发布条数。三者都只统计同一组实际
    保留的记录——同一发布的正文被多个订阅者持有或同时留在窗口里只计
    一条、一份长度。

    :meth:`receive` 补齐消息时返回 ``(publication_id, flow, seq)``；发布
    编号在实例内从 1 递增。交付侧放不下时抛 :class:`PublishFull` 且该
    分片整片未接收，可把同一末片原样重试。:meth:`report` 与
    :class:`FragmentReceiver` 的 ``(complete, ranges)`` 契约一致，报告
    可直接交给 :meth:`FragmentEgress.feedback`。
    """

    def __init__(self, flows, *, receive_budget=1048576,
                 delivery_budget=4194304, delivery_slots=4096,
                 replay_limit=128):
        try:
            flow_set = set(flows)
        except TypeError:
            raise ValueError("flows must be an iterable of flow numbers") from None
        if not 1 <= len(flow_set) <= FRAG_MAX_FLOWS:
            raise ValueError("TelemetryGateway supports 1 to 256 flows")
        for flow in flow_set:
            if not _strict_int(flow) or not 1 <= flow <= 65535:
                raise ValueError("flow numbers must be ints in 1..65535")
        if not _strict_int(receive_budget) or not 1 <= receive_budget <= 1048576:
            raise ValueError("receive_budget must be an int in 1..1048576")
        if not _strict_int(delivery_budget) or not 1 <= delivery_budget <= 4194304:
            raise ValueError("delivery_budget must be an int in 1..4194304")
        if not _strict_int(delivery_slots) or not 1 <= delivery_slots <= 4096:
            raise ValueError("delivery_slots must be an int in 1..4096")
        if not _strict_int(replay_limit) or not 0 <= replay_limit <= 128:
            raise ValueError("replay_limit must be an int in 0..128")

        self._receiver = FragmentReceiver(flow_set, receive_budget=receive_budget)
        self._flows = flow_set
        self._delivery_budget = delivery_budget
        self._delivery_slots = delivery_slots
        self._replay_limit = replay_limit

        self._next_pid = 1
        self._next_handle = 1
        self._records = {}            # publication_id -> _Publication
        self._window = deque()        # 回放窗口内的 publication_id，升序
        self._subs = {}               # handle -> _Subscription
        self._retained_bytes = 0
        self._retained_slots = 0

    # ------------------------------------------------------------------
    # 接收、发布与报告
    # ------------------------------------------------------------------
    def receive(self, datagram):
        """接收一个 UDP 负载；补齐消息时返回 ``(publication_id, flow, seq)``。"""
        snapshot = None
        if self._would_complete(datagram):
            flow = _FRAG_HEADER.unpack_from(datagram)[0]
            snapshot = self._snapshot_receiver(flow)
        result = self._receiver.receive(datagram)
        if result is None:
            return None
        flow, seq, message = result
        try:
            return self._publish(flow, seq, message)
        except PublishFull:
            self._restore_receiver(flow, snapshot)
            raise

    def report(self, flow, seq):
        """沿用分片接收端的 ``(complete, ranges)`` 报告契约。"""
        return self._receiver.report(flow, seq)

    def buffered_bytes(self):
        """交付侧实际保留的正文总字节（同一发布只计一份）。"""
        return self._retained_bytes

    def _would_complete(self, datagram):
        """判断一个分片是否可能补齐当前消息；只用于决定是否预存快照。

        结果不参与合法性判断：非法、冲突或超预算的分片仍由接收端抛出
        原有错误。预测为真时接收端只可能交付消息或抛错，绝不会静默接收。
        """
        if not isinstance(datagram, (bytes, bytearray, memoryview)):
            return False
        length = len(datagram)
        if length <= FRAG_HEADER_SIZE or length > FRAG_MAX_DATAGRAM:
            return False
        try:
            flow, seq, total, offset = _FRAG_HEADER.unpack_from(datagram)
        except struct.error:
            return False
        if flow not in self._flows:
            return False
        end = offset + (length - FRAG_HEADER_SIZE)
        if not (1 <= seq <= FRAG_MAX_SEQ and 1 <= total <= FRAG_MAX_MESSAGE):
            return False
        if offset % FRAG_ALIGN or not 0 <= offset < total:
            return False
        if end > total or (end != total and end % FRAG_ALIGN):
            return False
        if seq != self._receiver._expected[flow]:
            return False
        partial = self._receiver._pending.get(flow)
        if partial is not None and partial.total != total:
            return False
        pieces = [] if partial is None else [
            (start, stop) for start, stop, _ in partial.pieces]
        merged = _merge_ranges(pieces + [(offset, end)])
        return merged == [(0, total)]

    def _snapshot_receiver(self, flow):
        partial = self._receiver._pending.get(flow)
        if partial is None:
            pending = None
        else:
            pending = (partial, list(partial.pieces), list(partial.starts),
                       partial.retained)
        return (self._receiver._expected[flow], pending,
                self._receiver._retained_bytes)

    def _restore_receiver(self, flow, snapshot):
        """回滚一次尚未兑现的补齐：末片等同从未被接收。"""
        expected, pending, retained = snapshot
        self._receiver._expected[flow] = expected
        self._receiver._retained_bytes = retained
        if pending is None:
            self._receiver._pending.pop(flow, None)
        else:
            partial, pieces, starts, retained_piece = pending
            partial.pieces = pieces
            partial.starts = starts
            partial.retained = retained_piece
            self._receiver._pending[flow] = partial

    def _publish(self, flow, seq, message):
        targets = [sub for sub in self._subs.values() if flow in sub.flows]
        if self._replay_limit == 0 and not targets:
            # 没有交付义务、也不需要回放：直接完成，不保留正文。
            return (self._take_pid(), flow, seq)

        size = len(message)
        obligation = {pid: pub for pid, pub in self._records.items()
                      if pub.subs > 0}
        base_slots = len(obligation)
        base_bytes = sum(pub.size for pub in obligation.values())

        # 必须保留“既有交付义务 + 本次发布”；放不下则整次发布失败。
        if (base_slots + 1 > self._delivery_slots
                or base_bytes + size > self._delivery_budget):
            raise PublishFull(flow)

        # 回放窗口：在“上一次窗口 + 本次发布”中，从新到旧贪心取最长的
        # 连续后缀，条数不超过 replay_limit，且与新发布合并后仍能放下。
        chosen = []                   # 已选中的旧窗口发布，新到旧
        extra_slots = 0
        extra_bytes = 0
        for pid in reversed(self._window):
            if len(chosen) + 1 >= self._replay_limit:
                break
            pub = self._records.get(pid)
            if pid in obligation:
                chosen.append(pid)    # 已因交付义务计费，加入窗口不增加成本
                continue
            if (base_slots + 1 + extra_slots + 1 > self._delivery_slots
                    or base_bytes + size + extra_bytes + pub.size
                    > self._delivery_budget):
                break                 # 后缀一旦断开，更老的记录不能越过
            chosen.append(pid)
            extra_slots += 1
            extra_bytes += pub.size

        pid = self._take_pid()
        in_window = self._replay_limit > 0
        record = _Publication(pid, flow, seq, message, len(targets), in_window)
        self._records[pid] = record
        self._retained_bytes += record.size
        self._retained_slots += 1

        window = list(reversed(chosen))
        if in_window:
            window.append(pid)
        keep = set(window)
        for old_pid in self._window:
            if old_pid in keep:
                continue
            old = self._records.get(old_pid)
            if old is None:
                continue
            old.in_window = False
            if old.subs == 0:
                self._drop_record(old)
        self._window = deque(window)

        for sub in targets:
            sub.pending.append(pid)
        return (pid, flow, seq)

    def _take_pid(self):
        pid = self._next_pid
        self._next_pid += 1
        return pid

    def _drop_record(self, record):
        del self._records[record.pid]
        self._retained_bytes -= record.size
        self._retained_slots -= 1

    # ------------------------------------------------------------------
    # 订阅、读取与确认
    # ------------------------------------------------------------------
    def subscribe(self, flows, *, replay=0):
        """建立订阅并返回实例内不复用的句柄。

        ``flows`` 必须是已配置的 1–256 个流号的非空集合；``replay`` 为
        0–128，先从当前回放窗口取至多 ``replay`` 条匹配的历史，再接收
        订阅创建之后成功发布的所有匹配消息。
        """
        try:
            flow_set = frozenset(flows)
        except TypeError:
            raise ValueError("flows must be an iterable of flow numbers") from None
        if not 1 <= len(flow_set) <= FRAG_MAX_FLOWS:
            raise ValueError("a subscription needs 1 to 256 flows")
        for flow in flow_set:
            if not _strict_int(flow) or not 1 <= flow <= 65535:
                raise ValueError("flow numbers must be ints in 1..65535")
        if not _strict_int(replay) or not 0 <= replay <= 128:
            raise ValueError("replay must be an int in 0..128")
        for flow in flow_set:
            if flow not in self._flows:
                raise KeyError(flow)
        if len(self._subs) >= _TGW_MAX_SUBSCRIPTIONS:
            raise QueueFull("subscriptions")
        if self._next_handle > _TGW_MAX_HANDLE:
            raise OverflowError("subscription handle space exhausted")

        handle = self._next_handle
        self._next_handle += 1
        sub = _Subscription(handle, flow_set)
        self._subs[handle] = sub

        history = [] if replay == 0 else [
            pid for pid in self._window
            if self._records[pid].flow in flow_set][-replay:]
        for pid in history:
            record = self._records[pid]
            record.subs += 1
            sub.pending.append(pid)
        return handle

    def peek(self, handle):
        """返回订阅第一条待确认的 ``(pid, flow, seq, message)``，不推进。"""
        sub = self._sub_for(handle)
        if not sub.pending:
            return None
        record = self._records[sub.pending[0]]
        return (record.pid, record.flow, record.seq, record.message)

    def ack(self, handle, publication_id):
        """确认订阅当前的第一条发布；只允许确认队首。"""
        sub = self._sub_for(handle)
        if not _strict_int(publication_id):
            raise ValueError("publication_id must be a plain integer")
        if not sub.pending:
            raise ValueError("acknowledgement on an empty subscription")
        head = sub.pending[0]
        if publication_id != head:
            raise ValueError("acknowledgement must target the first pending publication")
        sub.pending.popleft()
        record = self._records[head]
        record.subs -= 1
        if record.subs == 0 and not record.in_window:
            self._drop_record(record)
        return None

    def unsubscribe(self, handle):
        """注销订阅，释放它全部尚未确认的交付义务。"""
        sub = self._sub_for(handle)
        del self._subs[handle]
        while sub.pending:
            record = self._records[sub.pending.popleft()]
            record.subs -= 1
            if record.subs == 0 and not record.in_window:
                self._drop_record(record)
        return None

    def _sub_for(self, handle):
        if not _strict_int(handle):
            raise ValueError("subscription handle must be a plain integer")
        sub = self._subs.get(handle)
        if sub is None:
            raise KeyError(handle)
        return sub
