"""仅使用 127.0.0.1 实际验证 WebSocket 订阅、重连及调仓换订。"""
import json
import logging
import threading
import time
import unittest
from urllib.parse import urlsplit

import basis_bot_v3 as b

try:
    from websockets.sync.client import connect
    from websockets.sync.server import serve
    from websockets.exceptions import ConnectionClosed
except ImportError:
    connect = None


@unittest.skipIf(connect is None, "需要 websockets==16.0")
class WebSocketLocalTest(unittest.TestCase):
    def test_subscription_and_reconnect(self):
        logging.getLogger("websockets").setLevel(logging.ERROR)
        counters = {"spot": 0, "linear": 0}
        changes = []
        refresh = threading.Event()
        guard = threading.Lock()
        old = b.LOG.disabled
        b.LOG.disabled = True
        self.addCleanup(setattr, b.LOG, "disabled", old)

        def server_handler(sock):
            category = sock.request.path[1:]
            with guard:
                counters[category] += 1
                ix = counters[category]
            try:
                while True:
                    event = json.loads(sock.recv(timeout=8))
                    if event["op"] == "ping":
                        sock.send('{"op":"pong"}')
                        continue
                    sock.send(json.dumps({"op": event["op"], "success": True}))
                    with guard:
                        changes.append((category, event["op"], event["args"]))
                    if event["op"] != "subscribe":
                        continue
                    if category == "spot" and ix == 1:
                        sock.close(code=1011, reason="intentional disconnect")
                        return
                    bid, ask = (".998", "1") if category == "spot" else ("1.06", "1.061")
                    for topic in event["args"]:
                        sym = topic.split(".")[-1]
                        sock.send(json.dumps({"type": "snapshot", "ts": b.ms(), "topic": topic,
                                              "data": {"s": sym, "a": [[ask, "90"]],
                                                       "b": [[bid, "100"]], "u": 15}}))
                        if sym == "NEWUSDT":
                            refresh.set()
            except (ConnectionClosed, TimeoutError):
                pass

        with serve(server_handler, "127.0.0.1", 0) as server:
            port = server.socket.getsockname()[1]
            task = threading.Thread(target=server.serve_forever, daemon=True)
            task.start()

            def connector(url, **kwargs):
                category = urlsplit(url).path.split("/")[-1]
                return connect(f"ws://127.0.0.1:{port}/{category}", proxy=None, **kwargs)

            radar = b.Radar("paper", b.Options())
            try:
                radar.targets(["SAMPLEUSDT"])
                radar.start(connector)
                self.assertTrue(radar.wake.wait(6), counters)
                self.assertEqual(radar.candidates()[0][1], "SAMPLEUSDT")
                self.assertGreaterEqual(counters["spot"], 2)
                radar.targets([], held="NEWUSDT")
                self.assertTrue(refresh.wait(3))
                deadline = time.monotonic() + 3
                while not radar.candidates() and time.monotonic() < deadline:
                    time.sleep(.04)
                self.assertEqual(radar.candidates()[0][1], "NEWUSDT")
                self.assertTrue(any(x[1] == "unsubscribe" for x in changes))
            finally:
                radar.close()
                server.shutdown()
                task.join(2)
            self.assertFalse(any(t.is_alive() for t in radar.threads))

    def test_private_stream_auth_and_order_push(self):
        logging.getLogger("websockets").setLevel(logging.ERROR)
        old = b.LOG.disabled
        b.LOG.disabled = True
        self.addCleanup(setattr, b.LOG, "disabled", old)
        authed = threading.Event()

        def private_handler(sock):
            try:
                auth_msg = json.loads(sock.recv(timeout=5))
                self.assertEqual(auth_msg["op"], "auth")
                self.assertEqual(auth_msg["args"][0], "local-key")
                sock.send(json.dumps({"op": "auth", "success": True, "retCode": 0}))
                sub_msg = json.loads(sock.recv(timeout=5))
                self.assertEqual(sub_msg, {"op": "subscribe", "args": ["order"]})
                sock.send(json.dumps({"op": "subscribe", "success": True, "retCode": 0}))
                authed.set()
                sock.send(json.dumps({
                    "topic": "order",
                    "data": [{
                        "symbol": "TESTUSDT", "side": "Buy", "orderLinkId": "bb3-live-ws",
                        "orderId": "77", "orderStatus": "Filled", "cumExecQty": "30",
                        "cumExecValue": "30.3", "cumFeeDetail": {"USDT": "0.01515"},
                        "updatedTime": str(b.ms()),
                    }],
                }))
                while True:
                    msg = json.loads(sock.recv(timeout=4))
                    if msg.get("op") == "ping":
                        sock.send('{"op":"pong"}')
            except (ConnectionClosed, TimeoutError):
                pass

        with serve(private_handler, "127.0.0.1", 0) as server:
            port = server.socket.getsockname()[1]
            task = threading.Thread(target=server.serve_forever, daemon=True)
            task.start()
            wake = threading.Event()
            stream = b.PrivateStream("testnet", ("local-key", "local-secret"), b.Options(), wake)
            try:
                stream.start(lambda url, **kw: connect(f"ws://127.0.0.1:{port}/private", proxy=None, **kw))
                self.assertTrue(authed.wait(4))
                row = stream.get_terminal("bb3-live-ws", wait_s=3.0)
                self.assertIsNotNone(row)
                self.assertEqual(row["orderId"], "77")
                self.assertTrue(wake.is_set())
            finally:
                stream.close()
                server.shutdown()
                task.join(2)
            self.assertFalse(stream.thread and stream.thread.is_alive())


if __name__ == "__main__":
    unittest.main()

