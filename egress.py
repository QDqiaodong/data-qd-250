"""Single-owner weighted deficit round robin for bounded datagram queues."""

from collections import deque
from dataclasses import dataclass, field


class QueueFull(Exception):
    pass


@dataclass
class _Flow:
    quantum: int
    pending: deque = field(default_factory=deque)
    queued_bytes: int = 0
    credit: int = 0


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

    def queued_bytes(self, flow):
        return self._flows[flow].queued_bytes

    def enqueue(self, flow, payload):
        state = self._flows[flow]
        if not isinstance(payload, bytes) or not 1 <= len(payload) <= self._frame_limit:
            raise ValueError("datagram must contain 1 to frame_limit bytes")
        if state.queued_bytes + len(payload) > self._flow_limit:
            raise QueueFull(flow)
        if not state.pending:
            self._active.append(flow)
        state.pending.append(payload)
        state.queued_bytes += len(payload)

    def send_next(self, send):
        """Try one whole datagram through send(bytes) -> int and return its flow and byte count."""
        while self._active:
            name = self._active[0]
            state = self._flows[name]
            if not self._started_visit:
                state.credit += state.quantum
                self._started_visit = True
            data = state.pending[0]
            if len(data) > state.credit:
                self._active.rotate(-1)
                self._started_visit = False
                continue

            sent = send(data)
            if type(sent) is not int or sent != len(data):
                raise OSError("egress sink did not accept the whole datagram")
            state.pending.popleft()
            state.credit -= sent
            state.queued_bytes -= sent
            if not state.pending:
                self._active.popleft()
                state.credit = 0
                self._started_visit = False
            return name, sent
        return None
