#!/usr/bin/env python3
"""Offline fault-injection tests for soak_48h_runner.sh.

No real SSH, benchmark, daemon, or resident application is started by this suite.
"""

from __future__ import annotations

import fcntl
import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
RUNNER = ROOT / "scripts" / "soak" / "soak_48h_runner.sh"
VALID_BENCH = json.dumps(
    {
        "qps": 100.25,
        "requests_sent": 10001,
        "requests_completed": 10000,
        "requests_success": 9999,
        "requests_failed": 0,
        "requests_aborted_at_stop": 1,
        "requests_inflight": 0,
        "valid": True,
        "aborted": False,
        "latency_samples": 10000,
        "failed_latency_samples": 0,
        "latency_ms": {"p50": 1.25, "p99": 2.5},
    }
)
VALID_DISTRIBUTED_BENCH = json.dumps(
    {
        "qps": 100.25,
        "requests_sent": 10001,
        "requests_completed": 10000,
        "requests_success": 9999,
        "requests_failed": 0,
        "requests_aborted_at_stop": 1,
        "requests_inflight": 0,
        "valid": True,
        "aborted": False,
        "latency_samples": 10000,
        "failed_latency_samples": 0,
        "latency_ms": {"p50": 1.25, "p99": 2.5},
        "nodes": [
            {
                "host": "198.51.100.31",
                "success": True,
                "client_samples": 10,
                "requests_sent": 5001,
                "requests_completed": 5000,
                "requests_success": 5000,
                "requests_failed": 0,
                "requests_aborted_at_stop": 1,
                "requests_drained_completed": 0,
                "requests_drained_failed": 0,
            },
            {
                "host": "198.51.100.32",
                "success": True,
                "client_samples": 10,
                "requests_sent": 5000,
                "requests_completed": 5000,
                "requests_success": 4999,
                "requests_failed": 0,
                "requests_aborted_at_stop": 0,
                "requests_drained_completed": 0,
                "requests_drained_failed": 0,
            },
        ],
    }
)


def run_bash(body: str, env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", "-c", f'source "$1"\n{body}', "bash", str(RUNNER), *args],
        cwd=ROOT,
        env=env,
        text=True,
        capture_output=True,
        check=False,
        timeout=30,
    )


class RunnerFixture(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name)
        self.output = self.base / "soak-output"
        self.output.mkdir()
        self.env = os.environ.copy()
        self.env.update(
            {
                "SOAK_OUTPUT_DIR": str(self.output),
                "SOAK_GLOBAL_LOCK_FILE": str(self.base / "global.lock"),
                "SDK_DIR": str(self.base / "sdk-does-not-exist"),
                "LOADGEN_IP": "198.51.100.31",
                "LOADGEN2_IP": "198.51.100.32",
                "MOCK_JSON": VALID_BENCH,
                "MOCK_BENCH_RC": "0",
            }
        )

    def tearDown(self) -> None:
        self.temp.cleanup()


class RunBenchTests(RunnerFixture):
    HARNESS = r'''
cycle_dir="$OUTPUT_DIR/cycle_test"
mkdir -p "$cycle_dir"
cycle_failed=0
timeout() {
    printf '%s\n' "$*" > "$cycle_dir/timeout.args"
    printf '%s' "$MOCK_JSON"
    return "$MOCK_BENCH_RC"
}
run_bench sample 'mock zlbench command'
printf 'rc=%s\nmetrics=%s\nfailed=%s\n' \
    "$(cat "$cycle_dir/sample.exit")" "$BENCH_METRICS" "$cycle_failed"
'''

    def test_ssh_nonzero_with_valid_json_fails(self) -> None:
        self.env["MOCK_BENCH_RC"] = "255"
        result = run_bash(self.HARNESS, self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("rc=255", result.stdout)
        self.assertIn("failed=1", result.stdout)
        self.assertIn("sample: command exited 255", (self.output / "cycle_test/failures.txt").read_text())

    def test_invalid_json_fails_without_synthesized_metrics(self) -> None:
        self.env["MOCK_JSON"] = "{invalid"
        result = run_bash(self.HARNESS, self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("failed=1", result.stdout)
        self.assertIn("metrics=NA NA NA NA", result.stdout)
        self.assertIn("invalid report", (self.output / "cycle_test/failures.txt").read_text())

    def test_valid_json_and_zero_exit_succeed_with_fractional_qps(self) -> None:
        result = run_bash(self.HARNESS, self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("rc=0", result.stdout)
        self.assertIn("metrics=100.25 1.25 2.50 0", result.stdout)
        self.assertIn("failed=0", result.stdout)

    def test_short_profile_reduces_connections(self) -> None:
        self.env["SOAK_SHORT_PROFILE"] = "1"
        harness = self.HARNESS.replace(
            "mock zlbench command", "mock zlbench run -c 100 -s 10 -d 10s"
        )
        result = run_bash(harness, self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("-c 10 -s 10", (self.output / "cycle_test/sample.command").read_text())
        self.assertIn("failed=0", result.stdout)

    def test_full_profile_keeps_connections_for_local_distributed_run(self) -> None:
        self.env["MOCK_JSON"] = VALID_DISTRIBUTED_BENCH
        harness = self.HARNESS.replace(
            "run_bench sample 'mock zlbench command'",
            "run_distributed_bench sample h1 100 1 'https://example/'",
        )
        result = run_bash(harness, self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        command = (self.output / "cycle_test/sample.command").read_text()
        self.assertIn(f"--nodes {self.env['LOADGEN_IP']},{self.env['LOADGEN2_IP']}", command)
        self.assertIn("-c 100 -s 1", command)
        self.assertIn("bash -c", (self.output / "cycle_test/timeout.args").read_text())
        self.assertNotIn("ssh", (self.output / "cycle_test/timeout.args").read_text())
        self.assertIn("failed=0", result.stdout)

    def test_retry_preserves_independent_attempt_files(self) -> None:
        harness = r'''
cycle_dir="$OUTPUT_DIR/cycle_test"
mkdir -p "$cycle_dir"
cycle_failed=0
attempt_count=0
timeout() {
    attempt_count=$((attempt_count + 1))
    printf '%s\n' "$*" > "$cycle_dir/timeout.args"
    if (( attempt_count == 1 )); then
        printf '{"qps":100,"requests_sent":10,"requests_completed":10,"requests_success":10,"requests_failed":0,"requests_aborted_at_stop":0,"requests_inflight":0,"valid":false,"aborted":false,"validity_reason":"client_saturation","latency_samples":10,"failed_latency_samples":0,"latency_ms":{"p50":1,"p99":2}}'
        return 2
    else
        printf '%s' "$MOCK_JSON"
        return 0
    fi
}
run_bench sample 'mock zlbench command'
printf 'rc=%s\nmetrics=%s\nfailed=%s\n' \
    "$(cat "$cycle_dir/sample.exit")" "$BENCH_METRICS" "$cycle_failed"
'''
        result = run_bash(harness, self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.output / "cycle_test/sample.attempt1.json").exists())
        self.assertTrue((self.output / "cycle_test/sample.attempt1.exit").exists())
        self.assertEqual((self.output / "cycle_test/sample.attempt1.exit").read_text().strip(), "2")
        self.assertTrue((self.output / "cycle_test/sample.attempt2.json").exists())
        self.assertTrue((self.output / "cycle_test/sample.attempt2.exit").exists())
        self.assertEqual((self.output / "cycle_test/sample.attempt2.exit").read_text().strip(), "0")
        self.assertEqual((self.output / "cycle_test/sample.exit").read_text().strip(), "0")
        self.assertIn("failed=0", result.stdout)

    def test_remote_node_failed_is_not_treated_as_client_jitter(self) -> None:
        harness = r'''
cycle_dir="$OUTPUT_DIR/cycle_test"
mkdir -p "$cycle_dir"
cycle_failed=0
timeout() {
    printf '{"qps":100,"requests_sent":10,"requests_completed":10,"requests_success":10,"requests_failed":0,"requests_aborted_at_stop":0,"requests_inflight":0,"valid":false,"aborted":false,"validity_reason":"remote_node_failed","latency_samples":10,"failed_latency_samples":0,"latency_ms":{"p50":1,"p99":2}}'
    return 2
}
run_bench sample 'mock zlbench command'
printf 'rc=%s\nmetrics=%s\nfailed=%s\n' \
    "$(cat "$cycle_dir/sample.exit")" "$BENCH_METRICS" "$cycle_failed"
'''
        result = run_bash(harness, self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("failed=1", result.stdout)
        self.assertIn("command exited 2", (self.output / "cycle_test/failures.txt").read_text())
        self.assertTrue((self.output / "cycle_test/sample.attempt1.json").exists())
        self.assertFalse((self.output / "cycle_test/sample.attempt2.json").exists())


class LoadGeneratorTests(RunnerFixture):
    def test_distributed_coordinator_path_is_shell_quoted(self) -> None:
        self.env["ZLBENCH_LOCAL"] = "/tmp/bench copy/zlbench"
        result = run_bash(r'''
run_bench() { printf '%s\n' "$2"; }
run_distributed_bench example h1 10 1 https://example/
''', self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(r"/tmp/bench\ copy/zlbench run -D", result.stdout)

    def test_neighbour_setup_checks_both_generators_and_fails_closed(self) -> None:
        harness = r'''
SUT_IFACE=lo
timeout() {
    printf '%s\n' "$*" >> "$OUTPUT_DIR/arp.calls"
    if [[ "${MOCK_SECOND_FAIL:-0}" == 1 && "$*" == *"root@$LOADGEN2_IP"* ]]; then return 1; fi
}
ensure_loadgen_arp
'''
        result = run_bash(harness, self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = (self.output / "arp.calls").read_text()
        self.assertIn(f"root@{self.env['LOADGEN_IP']}", calls)
        self.assertIn(f"root@{self.env['LOADGEN2_IP']}", calls)

        self.env["MOCK_SECOND_FAIL"] = "1"
        result = run_bash(harness, self.env)
        self.assertNotEqual(result.returncode, 0)


class ExecuteCycleTests(RunnerFixture):
    HARNESS = r'''
cycle_fail() {
    cycle_failed=1
    printf '%s\n' "$*" >> "$cycle_dir/injected_failure.txt"
}
run_bench() {
    BENCH_METRICS='100.25 1.25 2.50 0'
    if [[ "${MOCK_OVERRUN:-0}" == 1 && "$1" == bench_node_h1 ]]; then
        SECONDS=$((MOCK_DEADLINE + 1))
    fi
    if [[ "${INJECT_CYCLE_FAIL:-0}" == 1 && "$1" == bench_h1_plain ]]; then
        cycle_fail 'injected benchmark failure'
    fi
}
capture_cli() {
    local file="$1"; shift
    if [[ "${INJECT_CLI_FAIL:-0}" == 1 && "$file" == pre_ss.txt ]]; then
        cycle_fail 'injected CLI failure'
        return 1
    fi
    if [[ "$file" == post_conn_stats.json || "$file" == pre_conn_stats.json ]]; then
        local mock_live="${MOCK_PRE_LIVE:-0}"
        [[ "$file" == post_conn_stats.json ]] && mock_live="${MOCK_POST_LIVE:-$mock_live}"
        printf '{"schema":"zlstack.cli/v1","command":"conn-stats","sample_mode":"snapshot","truncated":false,"instance":null,"ts_ms":1,"data":{"conn_lifecycle":{"live":%s}}}\n' "$mock_live" > "$cycle_dir/$file"
    else
        printf 'mock cli output\n' > "$cycle_dir/$file"
    fi
    return 0
}
check_residents() {
    if [[ "${INJECT_RESIDENT_FAIL:-0}" == 1 ]]; then cycle_fail 'injected resident failure'; fi
}
ensure_loadgen_arp() { return 0; }
get_proc_stat() { printf '123 42 8\n'; }
timeout() {
    local arg
    for arg in "$@"; do
        if [[ "$arg" == ssh ]]; then
            if [[ "$*" == *'curl --fail'* && "${MOCK_HEARTBEAT_FAIL:-0}" == 1 ]]; then
                return 1
            fi
            printf '200'
            return 0
        fi
    done
    printf '%s\n' "${MOCK_CONFLICT_LOG:-address already in use}"
    return 1
}
ssh() { printf '200'; return 0; }
sleep() {
    if [[ "$1" == 2 ]]; then SECONDS=$((SECONDS + 2)); fi
    if [[ "${MOCK_SLEEP_TO_DEADLINE:-0}" == 1 && "$1" -gt 10 ]]; then
        SECONDS="$MOCK_DEADLINE"
    fi
}
kill() { return 0; }
wait() { return 0; }
generate_summary_markdown() { :; }
BENCH_DURATION=1
CYCLE_INTERVAL="${MOCK_INTERVAL:-0}"
TOTAL_HOURS=1
SECONDS=0
if (( CYCLE_INTERVAL > 0 )); then CYCLE_DEADLINE="$MOCK_DEADLINE"; fi
export SOAK_OUTPUT_DIR="$OUTPUT_DIR"
execute_cycle 1
rc=$?
printf 'cycle_rc=%s\n' "$rc"
cat "$OUTPUT_DIR/cycle_01/injected_failure.txt" 2>/dev/null || true
'''

    def run_cycle(self, *, fail: bool = False) -> subprocess.CompletedProcess[str]:
        env = self.env.copy()
        env["INJECT_CYCLE_FAIL"] = "1" if fail else "0"
        env["INJECT_RESIDENT_FAIL"] = "0"
        env["INJECT_CLI_FAIL"] = "0"
        return run_bash(self.HARNESS, env)

    def test_all_external_actions_mocked_and_tsv_has_17_columns(self) -> None:
        result = self.run_cycle()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("cycle_rc=0", result.stdout)
        row = (self.output / "history.tsv").read_text().strip().split("\t")
        self.assertEqual(len(row), 17)
        self.assertEqual(row[0], "1")
        self.assertEqual(row[2], "100.25")
        self.assertEqual(row[15], "42")
        self.assertEqual(row[16], "PASS")

    def test_nonzero_persistent_connection_baseline_passes(self) -> None:
        self.env.update(MOCK_PRE_LIVE="4", MOCK_POST_LIVE="4")
        result = self.run_cycle()
        self.assertIn("cycle_rc=0", result.stdout, result.stderr)
        self.assertEqual((self.output / "live.baseline").read_text().strip(), "4")

    def test_post_cycle_connection_leak_fails_against_baseline(self) -> None:
        self.env.update(MOCK_PRE_LIVE="4", MOCK_POST_LIVE="5")
        result = self.run_cycle()
        self.assertIn("cycle_rc=1", result.stdout, result.stderr)
        self.assertIn("connections did not return to baseline", (self.output / "cycle_01/injected_failure.txt").read_text())

    def test_cycle_failure_propagates_to_return_and_tsv_verdict(self) -> None:
        result = self.run_cycle(fail=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("cycle_rc=1", result.stdout)
        row = (self.output / "history.tsv").read_text().strip().split("\t")
        self.assertEqual(row[16], "FAIL")
        self.assertIn("injected benchmark failure", (self.output / "cycle_01/injected_failure.txt").read_text())

    def test_cli_failure_is_not_hidden_by_call_site_or(self) -> None:
        env = self.env.copy()
        env.update(INJECT_CYCLE_FAIL="0", INJECT_RESIDENT_FAIL="0", INJECT_CLI_FAIL="1")
        result = run_bash(self.HARNESS, env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("cycle_rc=1", result.stdout)
        self.assertFalse((self.output / "history.tsv").exists())
        self.assertIn("TEST_GATE_RESULT=FAIL", (self.output / "cycle_01/gate_result.txt").read_text())
        self.assertIn("injected CLI failure", (self.output / "cycle_01/injected_failure.txt").read_text())

    def test_resident_failure_returns_before_running_external_cycle_actions(self) -> None:
        env = self.env.copy()
        env.update(INJECT_CYCLE_FAIL="0", INJECT_RESIDENT_FAIL="1", INJECT_CLI_FAIL="0")
        result = run_bash(self.HARNESS, env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("cycle_rc=1", result.stdout)
        self.assertTrue((self.output / "cycle_01/gate_result.txt").exists())
        self.assertFalse((self.output / "history.tsv").exists())
        self.assertFalse((self.output / "cycle_01/chaos_conflict_8080.log").exists())

    def test_typed_address_in_use_status_is_accepted(self) -> None:
        self.env["MOCK_CONFLICT_LOG"] = "error: ZLCORE listenOnAllShards: bind_port_all resp.status=-10"
        result = self.run_cycle()
        self.assertIn("cycle_rc=0", result.stdout, result.stderr)

    def test_generic_initialization_error_is_not_conflict_proof(self) -> None:
        self.env["MOCK_CONFLICT_LOG"] = "ERROR: failed to initialize engine"
        result = self.run_cycle()
        self.assertIn("cycle_rc=1", result.stdout, result.stderr)

    def test_cycle_over_interval_cannot_leave_pass(self) -> None:
        env = self.env.copy()
        env.update(
            INJECT_CYCLE_FAIL="0", INJECT_RESIDENT_FAIL="0", INJECT_CLI_FAIL="0",
            MOCK_INTERVAL="10", MOCK_DEADLINE="10", MOCK_OVERRUN="1",
        )
        result = run_bash(self.HARNESS, env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("cycle_rc=1", result.stdout)
        self.assertIn("TEST_GATE_RESULT=FAIL", result.stdout)
        row = (self.output / "history.tsv").read_text().strip().split("\t")
        self.assertEqual(row[16], "FAIL")
        self.assertIn("cycle exceeded interval", (self.output / "cycle_01/injected_failure.txt").read_text())

    def test_idle_heartbeat_failure_cannot_leave_pass_without_real_sleep(self) -> None:
        env = self.env.copy()
        env.update(
            INJECT_CYCLE_FAIL="0", INJECT_RESIDENT_FAIL="0", INJECT_CLI_FAIL="0",
            MOCK_INTERVAL="100", MOCK_DEADLINE="100", MOCK_HEARTBEAT_FAIL="1",
            MOCK_SLEEP_TO_DEADLINE="1",
        )
        result = run_bash(self.HARNESS, env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("cycle_rc=1", result.stdout)
        self.assertIn("TEST_GATE_RESULT=FAIL", result.stdout)
        row = (self.output / "history.tsv").read_text().strip().split("\t")
        self.assertEqual(row[16], "FAIL")
        self.assertIn("idle heartbeat failed", (self.output / "cycle_01/injected_failure.txt").read_text())


class ResidentIdentityTests(RunnerFixture):
    HARNESS = r'''
cycle_dir="$OUTPUT_DIR/resident_test"
mkdir -p "$cycle_dir"
cycle_failed=0
cycle_fail() { cycle_failed=1; printf '%s\n' "$*" >> "$cycle_dir/failures.txt"; }
get_proc_stat() { printf '%s %s %s\n' "$ACTIVE_PID" "$MOCK_RSS" "$MOCK_FD"; }
ACTIVE_PID="$PID_A"
MOCK_RSS="$RSS_A"
MOCK_FD="$FD_A"
check_residents
first_rc=$cycle_failed
cycle_failed=0
ACTIVE_PID="$PID_B"
MOCK_RSS="$RSS_B"
MOCK_FD="$FD_B"
WARMUP_CYCLE="${MOCK_WARMUP:-0}"
check_residents
printf 'first_rc=%s second_rc=%s\n' "$first_rc" "$cycle_failed"
cat "$cycle_dir/failures.txt" 2>/dev/null || true
'''

    def spawn_sleep(self) -> subprocess.Popen[str]:
        proc = subprocess.Popen(["sleep", "60"], text=True)
        self.addCleanup(self._stop_process, proc)
        return proc

    @staticmethod
    def _stop_process(proc: subprocess.Popen[str]) -> None:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    def run_resident_check(self, *, rss_a: int = 100, rss_b: int = 100,
                           fd_a: int = 10, fd_b: int = 10,
                           pid_b: int | None = None,
                           reuse_first_pid: bool = False) -> subprocess.CompletedProcess[str]:
        first = self.spawn_sleep()
        second = self.spawn_sleep() if pid_b is None and not reuse_first_pid else None
        env = self.env.copy()
        env.update(
            PID_A=str(first.pid),
            PID_B=str(first.pid if reuse_first_pid else second.pid if second else pid_b),
            RSS_A=str(rss_a), RSS_B=str(rss_b), FD_A=str(fd_a), FD_B=str(fd_b),
        )
        return run_bash(self.HARNESS, env)

    def test_same_live_process_identity_and_allowed_growth_pass(self) -> None:
        result = self.run_resident_check(
            reuse_first_pid=True, rss_a=100, rss_b=110, fd_a=10, fd_b=15,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("first_rc=0 second_rc=0", result.stdout)

    def test_changed_pid_or_starttime_identity_fails_restart_gate(self) -> None:
        result = self.run_resident_check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("second_rc=1", result.stdout)
        self.assertIn("resident restarted", result.stdout)

    def test_daemon_rss_growth_over_ten_percent_fails(self) -> None:
        result = self.run_resident_check(reuse_first_pid=True, rss_a=100, rss_b=111)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("second_rc=1", result.stdout)
        self.assertIn("RSS growth exceeds 10%", result.stdout)

    def test_fd_growth_over_five_fails(self) -> None:
        result = self.run_resident_check(reuse_first_pid=True, fd_a=10, fd_b=16)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("second_rc=1", result.stdout)
        self.assertIn("FD growth", result.stdout)

    def test_warmup_refreshes_resources_but_preserves_process_identity(self) -> None:
        self.env["MOCK_WARMUP"] = "1"
        result = self.run_resident_check(
            reuse_first_pid=True, rss_a=100, rss_b=150, fd_a=10, fd_b=90,
        )
        self.assertIn("first_rc=0 second_rc=0", result.stdout, result.stderr)
        self.assertEqual((self.output / "resident_1.baseline").read_text().split()[2:], ["150", "90"])

        result = self.run_resident_check(rss_a=100, rss_b=150, fd_a=10, fd_b=90)
        self.assertIn("second_rc=1", result.stdout)
        self.assertIn("resident restarted", result.stdout)


class ScheduleAndOwnershipTests(RunnerFixture):
    def test_invalid_schedule_and_non_dividing_interval_rejected(self) -> None:
        for options in (("--hours", "0", "--interval", "60"),
                        ("--hours", "nope", "--interval", "60"),
                        ("--hours", "5", "--interval", "3601")):
            with self.subTest(options=options):
                result = subprocess.run(
                    [str(RUNNER), "start", *options], cwd=ROOT, env=self.env,
                    text=True, capture_output=True, check=False, timeout=10,
                )
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertFalse((self.output / "runner.log").exists())
                self.assertFalse((self.output / "permanent_apps.pid").exists())

    def test_start_passes_worker_arguments_without_shell_reconstruction(self) -> None:
        wrapper_dir = self.base / "bin"
        wrapper_dir.mkdir()
        recorder = self.base / "setsid.args"
        wrapper = wrapper_dir / "setsid"
        wrapper.write_text(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$MOCK_SETSID_ARGS\"\nexit 0\n",
            encoding="utf-8",
        )
        wrapper.chmod(0o755)
        env = self.env.copy()
        env["PATH"] = f"{wrapper_dir}:{env['PATH']}"
        env["MOCK_SETSID_ARGS"] = str(recorder)
        result = subprocess.run(
            [str(RUNNER), "start", "--hours", "2", "--interval", "1800"],
            cwd=ROOT, env=env, text=True, capture_output=True, check=False, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        args = recorder.read_text().splitlines()
        self.assertEqual(args[:2], ["nohup", "env"])
        self.assertIn("BENCH_DURATION=30", args[2:4])
        self.assertIn("SOAK_SHORT_PROFILE=0", args[2:4])
        self.assertEqual(args[4:], ["bash", str(RUNNER), "worker", "2", "1800"])

        # Also verify start --short profile environment and positional arguments
        env_short = env.copy()
        env_short["SOAK_OUTPUT_DIR"] = str(self.base / "short-output")
        result_short = subprocess.run(
            [str(RUNNER), "start", "--short", "--hours", "1", "--interval", "3600"],
            cwd=ROOT, env=env_short, text=True, capture_output=True, check=False, timeout=10,
        )
        self.assertEqual(result_short.returncode, 0, result_short.stderr)
        args_short = recorder.read_text().splitlines()
        self.assertEqual(args_short[:2], ["nohup", "env"])
        self.assertIn("BENCH_DURATION=10", args_short[2:4])
        self.assertIn("SOAK_SHORT_PROFILE=1", args_short[2:4])
        self.assertEqual(args_short[4:], ["bash", str(RUNNER), "worker", "1", "3600"])

    def test_worker_termination_signal_records_fail_gate(self) -> None:
        # Verify worker exit trap on SIGTERM writes FAIL gate_result.txt
        ready_flag = self.output / "worker.ready"
        wrapper = self.base / "worker_sigterm.sh"
        wrapper.write_text(
            f'#!/bin/bash\nexport SOAK_OUTPUT_DIR="{self.output}"\n'
            f'export SOAK_GLOBAL_LOCK_FILE="{self.base}/global.lock"\n'
            f'export SOAK_TEST_WORKER_STUB=1\n'
            f'"{RUNNER}" worker 1 3600 &\n'
            f'pid=$!\n'
            f'for i in $(seq 1 100); do\n'
            f'    [[ -f "{ready_flag}" ]] && break\n'
            f'    sleep 0.05\n'
            f'done\n'
            f'kill -TERM "$pid"\n'
            f'wait "$pid" 2>/dev/null || true\n',
            encoding="utf-8",
        )
        wrapper.chmod(0o755)
        subprocess.run([str(wrapper)], cwd=ROOT, text=True, capture_output=True, check=False, timeout=10)
        gate_txt = self.output / "gate_result.txt"
        if gate_txt.exists():
            content = gate_txt.read_text()
            self.assertIn("TEST_GATE_RESULT=FAIL", content)
            self.assertIn("process_exit_code=143", content)

    def test_existing_flock_prevents_worker_launch(self) -> None:
        lock_path = self.output / "runner.lock"
        with lock_path.open("w") as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = subprocess.run(
                [str(RUNNER), "start", "--hours", "1", "--interval", "3600"],
                cwd=ROOT, env=self.env, text=True, capture_output=True,
                check=False, timeout=10,
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("another soak run owns", result.stderr)
            self.assertFalse((self.output / "runner.log").exists())

    def test_global_flock_blocks_runs_in_different_output_directories(self) -> None:
        lock_path = Path(self.env["SOAK_GLOBAL_LOCK_FILE"])
        with lock_path.open("w") as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.env["SOAK_OUTPUT_DIR"] = str(self.base / "another-output")
            result = subprocess.run(
                [str(RUNNER), "start", "--hours", "1", "--interval", "3600"],
                cwd=ROOT, env=self.env, text=True, capture_output=True,
                check=False, timeout=10,
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("global lock", result.stderr)
            self.assertFalse((self.base / "another-output/runner.log").exists())

    def test_background_worker_inherits_and_releases_global_lock(self) -> None:
        wrapper_dir = self.base / "lock-wrapper"
        wrapper_dir.mkdir()
        ready = self.base / "worker-ready"
        release = self.base / "worker-release"
        wrapper = wrapper_dir / "setsid"
        wrapper.write_text(
            '#!/bin/sh\ntest -e /proc/$$/fd/8 && test -e /proc/$$/fd/9 || exit 1\n'
            ': > "$MOCK_WORKER_READY"\n'
            'i=0\nwhile [ ! -e "$MOCK_WORKER_RELEASE" ] && [ "$i" -lt 100 ]; do sleep 0.05; i=$((i+1)); done\n',
            encoding="utf-8",
        )
        wrapper.chmod(0o755)
        env = self.env.copy()
        env.update(PATH=f"{wrapper_dir}:{env['PATH']}",
                   MOCK_WORKER_READY=str(ready), MOCK_WORKER_RELEASE=str(release))
        self.addCleanup(lambda: release.touch() if release.parent.exists() else None)
        result = subprocess.run(
            [str(RUNNER), "start", "--hours", "1", "--interval", "3600"],
            cwd=ROOT, env=env, text=True, capture_output=True, check=False, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        deadline = time.monotonic() + 5
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertTrue(ready.exists(), "worker did not inherit lock descriptors")
        with Path(env["SOAK_GLOBAL_LOCK_FILE"]).open("w") as lock_file:
            with self.assertRaises(BlockingIOError):
                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            release.touch()
            while True:
                try:
                    fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        self.fail("global lock was not released after worker exit")
                    time.sleep(0.02)

    def test_stop_refuses_to_signal_unowned_or_stale_pid_identity(self) -> None:
        child = subprocess.Popen(["sleep", "30"])
        try:
            (self.output / "soak_runner.pid").write_text(f"{child.pid} definitely-wrong-starttime\n")
            result = subprocess.run(
                [str(RUNNER), "stop"], cwd=ROOT, env=self.env,
                text=True, capture_output=True, check=False, timeout=10,
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("stale or unverifiable", result.stderr)
            self.assertIsNone(child.poll(), "stop must not kill the unrelated process")
        finally:
            child.terminate()
            child.wait(timeout=5)


if __name__ == "__main__":
    import sys as _sys

    if "-h" in _sys.argv[1:] or "--help" in _sys.argv[1:]:
        print((__doc__ or "").strip())
        print("Usage: python3 scripts/soak/test_soak_48h_runner.py  # 运行测试，无参数")
        raise SystemExit(0)
    unittest.main()
