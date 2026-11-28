import socket

from egress import Egress, QueueFull


def main():
    egress = Egress({"small": 6, "large": 6}, flow_limit=6, frame_limit=6)
    for data in (b"a1", b"a2", b"a3"):
        egress.enqueue("small", data)
    egress.enqueue("large", b"frame!")
    try:
        egress.enqueue("small", b"a4")
    except QueueFull as error:
        assert error.args == ("small",)
        print(f"small 队列满 → 拒绝新报文，保留 {egress.queued_bytes('small')} 字节")
    else:
        raise AssertionError("queue should have rejected overflow")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver, socket.socket(
            socket.AF_INET, socket.SOCK_DGRAM) as sender:
        receiver.bind(("127.0.0.1", 0))
        receiver.settimeout(2)
        sender.connect(receiver.getsockname())
        received = []
        counters = {}
        for _ in range(4):
            flow, size = egress.send_next(sender.send)
            data = receiver.recv(64)
            assert len(data) == size
            received.append(data.decode())
            counters[flow] = counters.get(flow, 0) + len(data)
        assert received == ["a1", "a2", "a3", "frame!"] and counters == {"small": 6, "large": 6}
        assert egress.send_next(sender.send) is None
        print(f"回环实际收到 {received}；每个流各发出 {counters}")


if __name__ == "__main__":
    main()
