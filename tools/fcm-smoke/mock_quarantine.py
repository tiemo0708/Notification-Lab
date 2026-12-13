"""Local fixture for one prepared campaign. Reject three posts, then recover."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from uuid import UUID, uuid4


class MockFcm(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # Never echo a request path, headers or body.

    def do_POST(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if self.path != "/send" or not 0 < length <= 8192:
                raise ValueError()
            if self.headers.get("Authorization") != "Bearer synthetic.oauth.access.token":
                raise ValueError()
            message = json.loads(self.rfile.read(length))["message"]
            if message["token"] != "synthetic_emulator_registration_token":
                raise ValueError()
            UUID(str(message["data"]["smokeId"]))
        except (ValueError, KeyError, TypeError, RecursionError):
            self.respond(400, {"error": {"code": 400}})
            return

        self.server.calls += 1
        if self.server.calls <= 3:
            self.respond(503, {"error": {"code": 503, "status": "UNAVAILABLE"}})
        else:
            self.respond(200, {"name": f"projects/synthetic-fcm-campaign/messages/{uuid4().hex}"})

    def respond(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        print(f"requests={self.server.calls} status={status}", flush=True)


class MockServer(HTTPServer):
    def __init__(self, port=18091):
        super().__init__(("127.0.0.1", port), MockFcm)
        self.calls = 0

    def get_request(self):
        connection, address = super().get_request()
        connection.settimeout(5)
        return connection, address


if __name__ == "__main__":
    with MockServer() as server:
        print("Mock FCM listening on http://127.0.0.1:18091/send", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
