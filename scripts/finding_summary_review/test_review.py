"""Exercise the standalone entry point with generated, non-sensitive fixtures."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


VIEWER = Path(__file__).with_name("review.py")
FLAGS = ("-I", "-S", "-B")
MAX_BYTES = 4 * 1024 * 1024
MAX_RECORDS = 10_000


def record(**changes):
    row = {
        "finding_id": "1",
        "severity": "low",
        "manual_status": "pending",
        "verification_state": "candidate",
        "assurance": "none",
        "evidence_version": 0,
        "verification_evidence_version": -1,
        "stale": False,
    }
    row.update(changes)
    return row


def document(*rows):
    return json.dumps({"format": "finding-summary/v1", "findings": rows}).encode("utf-8")


def command(*args, flags=FLAGS):
    return [sys.executable, *flags, str(VIEWER), *args]


def with_file(data, *args, flags=FLAGS):
    with tempfile.TemporaryFile("w+b") as source:
        source.write(data)
        source.seek(0)
        return subprocess.run(
            command(*args, flags=flags), stdin=source, capture_output=True, timeout=15,
        )


class FindingSummaryTests(unittest.TestCase):
    def decoded(self, result):
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stderr, b"")
        return result.stdout.decode("utf-8")

    def rejected(self, result, reason="invalid_summary"):
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertEqual(result.stdout, b"")
        self.assertEqual(result.stderr.splitlines(), [f"error: {reason}".encode()])

    def test_empty_summary_is_an_empty_result(self):
        out = self.decoded(with_file(document()))
        self.assertIn("记录数：0", out)
        self.assertIn("未独立核验来源", out)
        self.assertEqual(len(out.splitlines()), 4)

    def test_claims_stay_separate_and_precise(self):
        data = document(
            record(finding_id="9007199254740993", severity="high", manual_status="fixed",
                   verification_state="verified", assurance="semantic_verified",
                   evidence_version=9, verification_evidence_version=9, stale=True),
            record(finding_id="9223372036854775807", severity="info", manual_status="confirmed",
                   verification_state="legacy_unverified", assurance="evidence_bound"),
            record(finding_id="-9223372036854775808", severity="unknown", manual_status="unknown",
                   verification_state="unknown", assurance="unknown", evidence_version=-1,
                   verification_evidence_version=0),
            record(finding_id="0", evidence_version=9223372036854775807,
                   verification_evidence_version=-9223372036854775808),
        )
        lines = self.decoded(with_file(data)).splitlines()
        self.assertEqual(lines[-4:], [
            "9007199254740993\thigh\tfixed\tverified\tsemantic_verified\t9\t9\ttrue",
            "9223372036854775807\tinfo\tconfirmed\tlegacy_unverified\tevidence_bound\t0\t-1\tfalse",
            "-9223372036854775808\tunknown\tunknown\tunknown\tunknown\t-1\t0\tfalse",
            "0\tlow\tpending\tcandidate\tnone\t9223372036854775807\t-9223372036854775808\tfalse",
        ])
        self.assertTrue(any("按输入原值展示" in line for line in lines[:-4]))

    def test_strict_types_and_closed_enums(self):
        for key, value in (
            ("finding_id", 1), ("finding_id", "01"), ("finding_id", "+1"),
            ("finding_id", "-0"), ("finding_id", "1_0"), ("finding_id", "１"),
            ("finding_id", "9223372036854775808"), ("finding_id", "-9223372036854775809"),
            ("severity", "AUDIT-CANARY"), ("severity", []), ("manual_status", "AUDIT-CANARY"),
            ("verification_state", "AUDIT-CANARY"), ("assurance", "AUDIT-CANARY"),
            ("evidence_version", None), ("evidence_version", True), ("evidence_version", 1.0),
            ("evidence_version", 9223372036854775808), ("evidence_version", -9223372036854775809),
            ("verification_evidence_version", "0"), ("verification_evidence_version", None),
            ("verification_evidence_version", False), ("stale", 0), ("stale", "false"),
        ):
            with self.subTest(key=key, value=value):
                self.rejected(with_file(document(record(), record(**{"finding_id": "2", key: value}))))

    def test_invalid_framing_and_duplicate_keys(self):
        without_field = record()
        del without_field["assurance"]
        for name, data in (
            ("empty file", b""),
            ("top-level array", b"[]"),
            ("wrong format", document().replace(b"/v1", b"/v2")),
            ("extra envelope field", document()[:-1] + b',"extra":1}'),
            ("missing row key", document(without_field)),
            ("unknown row key", document(record(other="AUDIT-CANARY"))),
            ("scalar row", document(0)),
            ("null array", document().replace(b"[]", b"null")),
            ("duplicate identifier", document(record(), record())),
            ("duplicate translated key", document()[:-1] + b',"fi\\u006edings":[]}'),
            ("duplicate row key", document(record())[:-3] + b',"stale":true}]}'),
            ("trailing value", document() + b" {}"),
            ("non UTF-8", document() + b"\xff"),
            ("BOM", b"\xef\xbb\xbf" + document()),
            ("incomplete", document()[:-1]),
            ("unrelated binary", b"PK\x03\x04\x00\xff"),
        ):
            with self.subTest(name=name):
                self.rejected(with_file(data))

    def test_numeric_constants_and_depth_fail_cleanly(self):
        data = document(record())
        for bad in (b"NaN", b"Infinity", b"-Infinity", b"0e0", b"9" * 5000):
            with self.subTest(number=bad[:12]):
                self.rejected(with_file(data.replace(b'"evidence_version": 0', b'"evidence_version": ' + bad)))
        nested = data.replace(b"false", b"[" * 2000 + b"0" + b"]" * 2000)
        self.rejected(with_file(nested))

    def test_exact_byte_limit_and_one_beyond(self):
        data = document()
        at_limit = data + b" " * (MAX_BYTES - len(data))
        self.assertIn("记录数：0", self.decoded(with_file(at_limit)))
        self.rejected(with_file(at_limit + b" "), "too_many_bytes")

    def test_binary_read_preserves_crlf_and_control_byte(self):
        data = b'{\r\n"format":"finding-summary/v1",\r\n"findings":[]\r\n}\r\n'
        self.assertIn("记录数：0", self.decoded(with_file(data)))
        self.rejected(with_file(data + b"\x1a AUDIT-CANARY"))

    def test_oversize_does_not_read_ahead(self):
        with tempfile.TemporaryFile("w+b") as source:
            source.write(b" " * (MAX_BYTES + 16_384))
            source.seek(0)
            result = subprocess.run(command(), stdin=source, capture_output=True, timeout=15)
            self.rejected(result, "too_many_bytes")
            self.assertEqual(os.lseek(source.fileno(), 0, os.SEEK_CUR), MAX_BYTES + 1)

    def test_record_limit(self):
        rows = [record(finding_id=str(i)) for i in range(1, MAX_RECORDS + 1)]
        self.assertIn("记录数：10000", self.decoded(with_file(document(*rows))))
        self.rejected(with_file(document(*rows, record(finding_id="10001"))), "too_many_records")

    def test_only_preopened_regular_stdin_and_isolated_start(self):
        self.rejected(with_file(document(), "NOT_A_LOCAL_INPUT"), "arguments_not_accepted")
        self.rejected(with_file(document(), flags=("-E", "-S", "-B")), "isolated_python_required")
        pipe = subprocess.run(command(), input=document(), capture_output=True, timeout=15)
        self.rejected(pipe, "regular_stdin_required")
        with open(os.devnull, "rb") as device:
            result = subprocess.run(command(), stdin=device, capture_output=True, timeout=15)
        self.rejected(result, "regular_stdin_required")


if __name__ == "__main__":
    unittest.main(verbosity=2)
