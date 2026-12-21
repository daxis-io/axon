import asyncio
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from operator_relay import forward, read_request
from relay_gate import Denied, NS, Sample


def wire(body=b"{}"):
    return (b"POST /scan HTTP/1.1\r\nContent-Type: application/json\r\n"
            b"Content-Length: 2\r\nx-leaf-shared-secret: public-fixture\r\n\r\n" + body)


class RelayTest(unittest.IsolatedAsyncioTestCase):
    async def parse(self, request):
        reader = asyncio.StreamReader(limit=8192)
        reader.feed_data(request)
        reader.feed_eof()
        return await read_request(reader)

    async def test_preserves_exact_body(self):
        self.assertEqual(await self.parse(wire(b"{ ")), b"{ ")

    async def test_rejects_duplicate_length_and_transfer_encoding(self):
        for h in (b"Content-Length: 2", b"Transfer-Encoding: chunked"):
            with self.assertRaises(Denied):
                await self.parse(wire().replace(b"x-leaf-shared-secret: public-fixture", h))

    async def test_rejects_other_paths(self):
        with self.assertRaisesRegex(Denied, "wrong_ingress"):
            await self.parse(wire().replace(b"/scan", b"/v3/tasks"))


class ForwardTest(unittest.TestCase):
    def setUp(self):
        self.gate = Mock(failed=False, uncertainty_ms=1)
        self.pin = {"expires_at_ms": 110750}
        self.held = 10 * NS
        self.stamp = Sample(100100 * NS, 30 * NS, 30 * NS)

    @patch("operator_relay.report")
    @patch("operator_relay.HTTPConnection")
    @patch("operator_relay.remaining", return_value=0.1)
    def test_checks_before_write_and_sends_fresh_headers(self, remaining, factory, report):
        conn = factory.return_value
        conn.getresponse.return_value = SimpleNamespace(status=200, read=lambda _: b"{}")
        with patch("operator_relay.clock", return_value=self.stamp):
            self.assertEqual(forward(self.gate, 1234, b"{}", self.held, self.pin), (200, b"{}"))
        conn.request.assert_called_once_with("POST", "/scan", b"{}", {
            "Content-Type": "application/json", "Connection": "close",
        })
        self.assertEqual(self.gate.check_time.call_count, 2)
        conn.close.assert_called_once()

    @patch("operator_relay.HTTPConnection")
    @patch("operator_relay.remaining", return_value=0.1)
    def test_late_after_connect_never_sends(self, remaining, factory):
        self.gate.check_time.side_effect = Denied("hold_timeout")
        with self.assertRaisesRegex(Denied, "hold_timeout"):
            forward(self.gate, 1234, b"{}", self.held, self.pin)
        factory.return_value.request.assert_not_called()
        factory.return_value.close.assert_called_once()


if __name__ == "__main__":
    unittest.main(verbosity=2)
