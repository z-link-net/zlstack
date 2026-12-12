#!/usr/bin/env python3
"""Unit tests for R4 lend_audit_validator."""

import unittest

from lend_audit_validator import LendAuditError, parse_expected_queues, validate_lend_audit


def make_entry(**overrides: object) -> dict:
    base = {
        "queue_id": 4,
        "app_id": 1,
        "instance_id": 0,
        "app_generation": 1,
        "app_state": "active",
        "epoch": 1,
        "chunk_base": 32768,
        "chunk_count": 256,
        "free": 256,
        "app_borrowed": 0,
        "retry_queued": 0,
        "protocol_owned": 0,
        "tx_submitted": 0,
        "cq_completed": 0,
        "quarantined": 0,
        "total_accounted": 256,
        "unique_identities": 256,
        "duplicate_returns": 0,
        "cross_gen_returns": 0,
        "unknown_queue_returns": 0,
        "out_of_bounds_chunks": 0,
        "late_cq_completions": 0,
        "cycles_detected": 0,
    }
    base.update(overrides)
    return base


class LendAuditValidatorTests(unittest.TestCase):
    def test_accepts_nonzero_queues_and_multi_app_non_overlapping(self) -> None:
        payload = {
            "schema_version": 1,
            "view": "lend-audit",
            "queues": [
                make_entry(queue_id=4, app_id=1, chunk_base=0, chunk_count=256, free=200, app_borrowed=56),
                make_entry(queue_id=4, app_id=2, chunk_base=256, chunk_count=256, free=256),
                make_entry(queue_id=5, app_id=1, chunk_base=0, chunk_count=256, free=256),
            ],
        }
        summary = validate_lend_audit(payload, expected_queues=parse_expected_queues("4-5"))
        self.assertEqual(summary["queues_observed"], [4, 5])
        self.assertEqual(summary["partition_count"], 3)

    def test_rejects_same_partition_active_and_quarantined(self) -> None:
        payload = {
            "schema_version": 1,
            "view": "lend-audit",
            "queues": [
                make_entry(queue_id=4, app_id=1, app_state="active"),
                make_entry(queue_id=4, app_id=1, app_state="quarantined"),
            ],
        }
        with self.assertRaisesRegex(LendAuditError, "conflicting states"):
            validate_lend_audit(payload)

    def test_rejects_overlapping_app_ranges(self) -> None:
        payload = {
            "schema_version": 1,
            "view": "lend-audit",
            "queues": [
                make_entry(queue_id=4, app_id=1, chunk_base=0, chunk_count=256),
                make_entry(queue_id=4, app_id=2, chunk_base=128, chunk_count=256),
            ],
        }
        with self.assertRaisesRegex(LendAuditError, "Overlapping chunk ranges"):
            validate_lend_audit(payload)

    def test_rejects_missing_and_extra_queues(self) -> None:
        payload_extra = {"schema_version": 1, "view": "lend-audit", "queues": [make_entry(queue_id=6)]}
        with self.assertRaisesRegex(LendAuditError, "Unexpected queue_id 6"):
            validate_lend_audit(payload_extra, expected_queues={4, 5})

        payload_missing = {"schema_version": 1, "view": "lend-audit", "queues": [make_entry(queue_id=4)]}
        with self.assertRaisesRegex(LendAuditError, "Missing expected queue_ids"):
            validate_lend_audit(payload_missing, expected_queues={4, 5})

    def test_rejects_missing_identity_fields(self) -> None:
        bad = make_entry()
        del bad["app_generation"]
        with self.assertRaisesRegex(LendAuditError, "missing required identity fields"):
            validate_lend_audit({"schema_version": 1, "view": "lend-audit", "queues": [bad]})

    def test_quiescent_check_requires_full_free_recovery(self) -> None:
        payload = {
            "schema_version": 1,
            "view": "lend-audit",
            "queues": [make_entry(queue_id=4, free=255, quarantined=1)],
        }
        with self.assertRaisesRegex(LendAuditError, "did not recover to baseline"):
            validate_lend_audit(payload, require_quiescent=True)


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/chaos/test_lend_audit_validator.py  # 运行测试，无参数")
        raise SystemExit(0)
    unittest.main()
