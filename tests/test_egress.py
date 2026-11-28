import socket
import unittest

from egress import Egress, QueueFull


class EgressTest(unittest.TestCase):
    def test_equal_quantum_shares_bytes_not_packet_count(self):
        egress = Egress({"small": 6, "large": 6})
        for i in range(1, 7):
            egress.enqueue("small", bytes([i]) * 2)
        for i in range(10, 12):
            egress.enqueue("large", bytes([i]) * 6)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver, socket.socket(
                socket.AF_INET, socket.SOCK_DGRAM) as sender:
            receiver.bind(("127.0.0.1", 0))
            receiver.settimeout(2)
            sender.connect(receiver.getsockname())
            observed = []
            while True:
                result = egress.send_next(sender.send)
                if result is None:
                    break
                payload = receiver.recv(65507)
                self.assertEqual(len(payload), result[1])
                observed.append((result[0], payload[0]))
        self.assertEqual(observed, [("small", 1), ("small", 2), ("small", 3), ("large", 10),
                                    ("small", 4), ("small", 5), ("small", 6), ("large", 11)])

    def test_quantum_weights_and_credit_carries_until_frame_is_eligible(self):
        egress = Egress({"a": 4, "b": 2})
        for _ in range(4):
            egress.enqueue("a", b"aaa")
            egress.enqueue("b", b"bb")
        actual = []
        for _ in range(5):
            actual.append(egress.send_next(len))
        self.assertEqual(actual, [("a", 3), ("b", 2), ("a", 3), ("b", 2), ("a", 3)])

    def test_empty_flow_loses_credit_before_reactivation(self):
        egress = Egress({"a": 4, "b": 2})
        egress.enqueue("a", b"a")
        self.assertEqual(egress.send_next(len), ("a", 1))
        egress.enqueue("a", b"aaaaa")
        egress.enqueue("b", b"bb")
        self.assertEqual(egress.send_next(len), ("b", 2))
        self.assertEqual(egress.send_next(len), ("a", 5))

    def test_backpressure_and_failed_send_preserve_queue(self):
        egress = Egress({"a": 4, "b": 4}, flow_limit=4, frame_limit=4)
        egress.enqueue("a", b"one!")
        egress.enqueue("b", b"two!")
        with self.assertRaises(QueueFull):
            egress.enqueue("a", b"x")

        def blocked(data):
            self.assertEqual(data, b"one!")
            raise BlockingIOError("would block")

        with self.assertRaises(BlockingIOError):
            egress.send_next(blocked)
        with self.assertRaises(OSError):
            egress.send_next(lambda _: 0)
        self.assertEqual(egress.queued_bytes("a"), 4)
        seen = []

        def delivered(data):
            seen.append(data)
            return len(data)

        self.assertEqual(egress.send_next(delivered), ("a", 4))
        self.assertEqual(egress.queued_bytes("a"), 0)
        self.assertEqual(egress.send_next(delivered), ("b", 4))
        self.assertEqual(seen, [b"one!", b"two!"])
        self.assertIsNone(egress.send_next(delivered))
