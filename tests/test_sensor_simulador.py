import unittest
from data_sources.sensor_simulador import parse_args, run_sensor, TOPIC_NAME


class FakeFuture:
    def __init__(self, should_fail=False):
        self.should_fail = should_fail

    def get(self, timeout=None):
        if self.should_fail:
            raise RuntimeError("Fallo simulado de entrega al broker")
        return {"ok": True}


class FakeProducer:
    def __init__(self, fail_on_calls=None):
        self.sent = []
        self.flushed = False
        self.closed = False
        self.fail_on_calls = set(fail_on_calls or [])
        self._call_count = 0

    def send(self, topic, payload):
        self._call_count += 1
        self.sent.append((topic, payload))
        return FakeFuture(should_fail=self._call_count in self.fail_on_calls)

    def flush(self):
        self.flushed = True

    def close(self):
        self.closed = True


class TestSensorSimulador(unittest.TestCase):
    def test_parse_args_defaults(self):
        args = parse_args([])
        self.assertEqual(args.patient_id, "PACIENTE-100")
        self.assertIsNone(args.max_samples)
        self.assertEqual(args.interval_seconds, 0.01)
        self.assertEqual(args.topic, TOPIC_NAME)

    def test_parse_args_custom_values(self):
        args = parse_args([
            "--patient-id", "PACIENTE-200",
            "--max-samples", "15",
            "--interval-seconds", "0.05",
            "--topic", "ecg_test",
        ])
        self.assertEqual(args.patient_id, "PACIENTE-200")
        self.assertEqual(args.max_samples, 15)
        self.assertEqual(args.interval_seconds, 0.05)
        self.assertEqual(args.topic, "ecg_test")

    def test_parse_args_invalid_max_samples(self):
        with self.assertRaises(SystemExit) as ctx:
            parse_args(["--max-samples", "0"])
        self.assertNotEqual(ctx.exception.code, 0)

        with self.assertRaises(SystemExit) as ctx:
            parse_args(["--max-samples", "-5"])
        self.assertNotEqual(ctx.exception.code, 0)

    def test_parse_args_invalid_interval_and_patient(self):
        with self.assertRaises(SystemExit) as ctx:
            parse_args(["--interval-seconds", "-0.1"])
        self.assertNotEqual(ctx.exception.code, 0)

        with self.assertRaises(SystemExit) as ctx:
            parse_args(["--patient-id", "   "])
        self.assertNotEqual(ctx.exception.code, 0)

    def test_bounded_send_two_distinct_patients_and_cleanup(self):
        signals = [0.1, -0.2, 0.35]

        p1 = FakeProducer()
        res1 = run_sensor(
            patient_id="PACIENTE-200",
            max_samples=5,
            interval_seconds=0,
            topic="ecg_test",
            producer=p1,
            signals=signals,
        )
        self.assertEqual(res1["attempted"], 5)
        self.assertEqual(res1["confirmed"], 5)
        self.assertEqual(res1["failed"], 0)
        self.assertTrue(p1.flushed)
        self.assertTrue(p1.closed)
        self.assertEqual(len(p1.sent), 5)
        for topic, payload in p1.sent:
            self.assertEqual(topic, "ecg_test")
            self.assertEqual(payload["patient_id"], "PACIENTE-200")
            self.assertIsInstance(payload["ecg_value"], float)
            self.assertIn("timestamp", payload)

        p2 = FakeProducer()
        res2 = run_sensor(
            patient_id="PACIENTE-300",
            max_samples=3,
            interval_seconds=0,
            topic="ecg_test",
            producer=p2,
            signals=signals,
        )
        self.assertEqual(res2["attempted"], 3)
        self.assertEqual(res2["confirmed"], 3)
        self.assertEqual(res2["failed"], 0)
        self.assertTrue(p2.flushed)
        self.assertTrue(p2.closed)
        self.assertTrue(all(msg["patient_id"] == "PACIENTE-300" for _, msg in p2.sent))

    def test_distinguishes_attempted_confirmed_and_failed(self):
        producer = FakeProducer(fail_on_calls={2, 4})
        result = run_sensor(
            patient_id="PACIENTE-ERR",
            max_samples=5,
            interval_seconds=0,
            topic="ecg_test",
            producer=producer,
            signals=[0.1, 0.2, 0.3, 0.4, 0.5],
        )
        self.assertEqual(result["attempted"], 5)
        self.assertEqual(result["confirmed"], 3)
        self.assertEqual(result["failed"], 2)
        self.assertTrue(producer.flushed)
        self.assertTrue(producer.closed)


if __name__ == "__main__":
    unittest.main()
