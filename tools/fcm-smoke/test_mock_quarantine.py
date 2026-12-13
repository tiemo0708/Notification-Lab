from http.client import HTTPConnection
import json
from threading import Thread
import unittest
from uuid import uuid4

from mock_quarantine import MockServer


class MockQuarantineTest(unittest.TestCase):
    def test_only_synthetic_requests_count_toward_recovery(self):
        with MockServer(port=0) as server:
            worker = Thread(target=server.serve_forever)
            worker.start()
            try:
                def send(smoke_id, token="synthetic_emulator_registration_token"):
                    client = HTTPConnection(*server.server_address, timeout=3)
                    try:
                        body = json.dumps({"message": {"token": token, "data": {"smokeId": smoke_id}}})
                        client.request("POST", "/send", body, {"Authorization": "Bearer synthetic.oauth.access.token"})
                        response = client.getresponse()
                        return response.status, json.loads(response.read())
                    finally:
                        client.close()

                original = str(uuid4())
                self.assertEqual(send(original, "other")[0], 400)
                self.assertEqual(send("invalid")[0], 400)
                for _ in range(3):
                    self.assertEqual(send(original)[0], 503)
                status, body = send(str(uuid4()))
                self.assertEqual(status, 200)
                self.assertTrue(body["name"].startswith("projects/synthetic-fcm-campaign/messages/"))
                self.assertEqual(server.calls, 4)
            finally:
                server.shutdown()
                worker.join()
