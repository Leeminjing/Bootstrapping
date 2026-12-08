import io
import json
import os
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch
from urllib.error import HTTPError

from touchstone_sdk import agent_result, read_input, verification_result
from touchstone_sdk.models import chat


class SDKTest(unittest.TestCase):
    def test_agent_envelope_and_explicit_zero_score(self):
        with patch("sys.stdin", io.StringIO('{"input":"hello"}')):
            value = read_input()
        output = io.StringIO()
        with redirect_stdout(output):
            agent_result(value["input"])
            verification_result({"correctness": 0})
        agent, verifier = (json.loads(line) for line in output.getvalue().splitlines())
        self.assertEqual(agent, {"output": "hello", "observations": []})
        self.assertEqual(verifier, {"scores": {"correctness": 0}})
        with self.assertRaises(ValueError):
            verification_result({"correctness": float("nan")})

    def test_agent_result_includes_gateway_timing_without_prompt_or_authentication(self):
        environment = {
            "MODEL_GATEWAY_URL": "https://gateway.example.test",
            "MODEL_GATEWAY_TOKEN": "fixture-model-token",
            "MODEL_GATEWAY_ENVIRONMENT_ID": "fixture-environment",
            "MODEL_GATEWAY_MODEL": "fixed-model",
        }
        success = io.BytesIO(b'{"choices":[{"message":{"content":"private completion"}}]}')
        success.status = 200
        denied = HTTPError(environment["MODEL_GATEWAY_URL"], 429, "private diagnostic", {}, None)
        with patch.dict(os.environ, environment), patch("touchstone_sdk.models.build_opener") as opener:
            opener.return_value.open.side_effect = [success, denied]
            messages = [{"role": "user", "content": "private prompt"}]
            answer = chat(messages, timeout=1, model="override")
            self.assertEqual(answer["choices"][0]["message"]["content"], "private completion")
            request = opener.return_value.open.call_args.args[0]
            self.assertEqual(json.loads(request.data)["model"], "fixed-model")
            with self.assertRaises(HTTPError):
                chat(messages, timeout=1)
        output = io.StringIO()
        with redirect_stdout(output):
            agent_result("answer")
        raw = output.getvalue()
        for secret in ("private prompt", "private completion", "private diagnostic", "fixture-model-token"):
            self.assertNotIn(secret, raw)
        results = json.loads(raw)["observations"]
        self.assertEqual([record["kind"] for record in results], ["model", "model"])
        self.assertEqual([record["output"]["status"] for record in results], ["succeeded", "failed"])
        self.assertEqual([record["output"]["http_status"] for record in results], [200, 429])
        self.assertTrue(all(record["output"]["duration_ms"] >= 0 for record in results))
