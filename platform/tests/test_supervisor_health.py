from __future__ import annotations

import socket
import subprocess
import tempfile
import threading
import time
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

from deploy import supervisor


@contextmanager
def local_listener(response: bytes | None, *, drip: bool = False):
    """An isolated TCP listener; never uses the installed Relay service."""
    stopping = threading.Event()
    requests = []
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(1)

        def serve():
            try:
                connection, _ = listener.accept()
                with connection:
                    connection.settimeout(1)
                    requests.append(connection.recv(4096))
                    if response is not None:
                        for data in ([bytes([byte]) for byte in response] if drip else [response]):
                            connection.sendall(data)
                            if drip and stopping.wait(0.04):
                                break
                    stopping.wait(1)
            except OSError:
                pass

        worker = threading.Thread(target=serve, daemon=True)
        worker.start()
        try:
            yield listener.getsockname()[1], requests
        finally:
            stopping.set()
            worker.join(2)


class ProbeTests(unittest.TestCase):
    def test_success_and_degraded_http_status_are_alive_without_waiting_for_body(self):
        for status in (200, 503):
            with self.subTest(status=status), local_listener(
                f"HTTP/1.1 {status} test\r\n".encode()
            ) as (port, requests):
                healthy, reason = supervisor.probe_http_liveness("127.0.0.1", port, 0.2)
                self.assertTrue(healthy)
                self.assertEqual(reason, f"http_{status}")
                self.assertIn(b"GET /healthz HTTP/1.0", requests[0])
                self.assertNotIn(b"Authorization", requests[0])

    def test_silent_listener_times_out(self):
        with local_listener(None) as (port, _):
            started = time.monotonic()
            self.assertEqual(
                supervisor.probe_http_liveness("127.0.0.1", port, 0.15),
                (False, "TimeoutError"),
            )
            self.assertLess(time.monotonic() - started, 0.8)

    def test_slow_status_line_cannot_extend_total_deadline(self):
        with local_listener(b"HTTP/1.1 200 OK\r\n", drip=True) as (port, _):
            started = time.monotonic()
            self.assertFalse(supervisor.probe_http_liveness("127.0.0.1", port, 0.15)[0])
            self.assertLess(time.monotonic() - started, 0.8)

    def test_non_http_listener_is_not_healthy(self):
        with local_listener(b"not an HTTP response\n") as (port, _):
            self.assertEqual(
                supervisor.probe_http_liveness("127.0.0.1", port, 0.2),
                (False, "invalid_http_status"),
            )

    def test_wildcard_bind_addresses_probe_loopback(self):
        for bind, loopback in (("0.0.0.0", "127.0.0.1"), ("::", "::1")):
            with self.subTest(bind=bind), mock.patch.object(
                supervisor.socket, "create_connection", side_effect=ConnectionRefusedError
            ) as connect:
                self.assertFalse(supervisor.probe_http_liveness(bind, 27831, 1)[0])
                self.assertEqual(connect.call_args.args[0], (loopback, 27831))


class WatchdogTests(unittest.TestCase):
    def setUp(self):
        self.now = 0.0
        self.clock = mock.patch.object(supervisor.time, "monotonic", side_effect=lambda: self.now).start()
        self.log = mock.patch.object(supervisor, "safe_log").start()
        self.probe = mock.patch.object(
            supervisor, "probe_http_liveness", return_value=(False, "TimeoutError")
        ).start()
        for name, value in (
            ("HEALTH_INTERVAL", 10), ("HEALTH_STARTUP_GRACE", 30),
            ("HEALTH_FAILURE_THRESHOLD", 3), ("HEALTH_RESTART_COOLDOWN", 60),
        ):
            mock.patch.object(supervisor, name, value).start()
        self.addCleanup(mock.patch.stopall)
        self.child = supervisor.Child("coordd", ["unused"], {}, monitor_http=True)
        self.process = mock.Mock(pid=12345, returncode=None)
        self.process.poll.side_effect = lambda: self.process.returncode

        def finish(**kwargs):
            self.process.returncode = 0
            return 0

        self.process.wait.side_effect = finish
        self.child.process = self.process
        self.child.log_handle = mock.Mock()
        self.child.next_health_check = 30

    def poll_at(self, when):
        self.now = when
        self.child.poll_and_restart()

    def test_startup_grace_and_probe_spacing(self):
        self.poll_at(29)
        self.probe.assert_not_called()
        self.poll_at(30)
        self.assertEqual(self.probe.call_count, 1)
        self.poll_at(39)
        self.assertEqual(self.probe.call_count, 1)
        self.process.terminate.assert_not_called()

    def test_live_but_silent_child_restarts_only_after_threshold_and_cooldown(self):
        self.poll_at(30)
        self.poll_at(40)
        self.process.terminate.assert_not_called()
        self.poll_at(50)
        self.process.terminate.assert_called_once()
        self.assertIsNone(self.child.process)
        self.assertEqual(self.child.next_start, 110)
        with mock.patch.object(self.child, "start") as start:
            self.poll_at(109)
            start.assert_not_called()
            self.poll_at(110)
            start.assert_called_once()

    def test_success_resets_consecutive_failures(self):
        self.probe.side_effect = [
            (False, "TimeoutError"), (False, "TimeoutError"), (True, "http_200"),
            (False, "TimeoutError"), (False, "TimeoutError"),
        ]
        for when in (30, 40, 50, 60, 70):
            self.poll_at(when)
        self.assertEqual(self.child.health_failures, 2)
        self.process.terminate.assert_not_called()

    def test_responsive_503_does_not_restart_a_database_degraded_service(self):
        self.probe.return_value = (True, "http_503")
        for when in range(30, 151, 10):
            self.poll_at(when)
        self.process.terminate.assert_not_called()
        self.assertEqual(self.child.health_failures, 0)

    def test_failed_termination_never_starts_second_child(self):
        self.process.wait.side_effect = subprocess.TimeoutExpired("child", 5)
        for when in (30, 40, 50):
            self.poll_at(when)
        self.assertIs(self.child.process, self.process)
        self.assertEqual(self.child.next_health_check, 110)
        with mock.patch.object(self.child, "start") as start:
            self.poll_at(100)
            start.assert_not_called()
        self.assertEqual(self.probe.call_count, 3)

    def test_late_exit_after_failed_termination_preserves_restart_cooldown(self):
        self.process.wait.side_effect = subprocess.TimeoutExpired("child", 5)
        for when in (30, 40, 50):
            self.poll_at(when)
        self.process.returncode = 1
        self.poll_at(51)
        self.assertIsNone(self.child.process)
        self.assertEqual(self.child.next_start, 110)
        with mock.patch.object(self.child, "start") as start:
            self.poll_at(109)
            start.assert_not_called()

    def test_dispatcher_does_not_use_the_http_watchdog(self):
        self.child.monitor_http = False
        self.poll_at(1000)
        self.probe.assert_not_called()

    def test_briefly_running_child_does_not_erase_crash_backoff(self):
        self.child.failures = 2
        self.poll_at(1)
        self.assertEqual(self.child.failures, 2)
        self.process.returncode = 1
        self.poll_at(2)
        self.assertEqual(self.child.failures, 3)
        self.assertEqual(self.child.next_start, 10)

    def test_start_resets_health_state_and_grants_new_grace(self):
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(
            supervisor, "LOG_ROOT", Path(folder)
        ), mock.patch.object(supervisor.subprocess, "Popen", return_value=self.process):
            self.child.health_failures = 3
            self.child.process = None
            self.now = 100
            self.child.start()
            self.assertEqual(self.child.next_health_check, 130)
            self.assertEqual(self.child.health_failures, 0)
            self.child.stop()


class ReadinessProbeAndObservabilityTests(unittest.TestCase):
    def test_default_startup_grace_is_90_seconds(self):
        self.assertEqual(supervisor.HEALTH_STARTUP_GRACE, 90)

    def test_readiness_probe_requires_http_200_without_auth(self):
        for status, expected_ready in ((200, True), (503, False), (504, False)):
            with self.subTest(status=status), local_listener(
                f"HTTP/1.1 {status} test\r\n".encode()
            ) as (port, requests):
                ready, reason = supervisor.probe_http_readiness("127.0.0.1", port, 0.2)
                self.assertEqual(ready, expected_ready)
                self.assertEqual(reason, f"http_{status}")
                self.assertIn(b"GET /readyz HTTP/1.0", requests[0])
                self.assertNotIn(b"Authorization", requests[0])

    def test_readiness_probe_timeout(self):
        with local_listener(None) as (port, _):
            self.assertEqual(
                supervisor.probe_http_readiness("127.0.0.1", port, 0.15),
                (False, "TimeoutError"),
            )

    def test_readiness_backoff_logs_and_never_restarts_child(self):
        now = [0.0]
        with (
            mock.patch.object(supervisor.time, "monotonic", side_effect=lambda: now[0]),
            mock.patch.object(supervisor, "safe_log") as log,
            mock.patch.object(supervisor, "probe_http_liveness", return_value=(True, "http_200")),
            mock.patch.object(supervisor, "probe_http_readiness") as ready_probe,
            mock.patch.object(supervisor, "HEALTH_STARTUP_GRACE", 90),
            mock.patch.object(supervisor, "HEALTH_INTERVAL", 10),
            mock.patch.object(supervisor, "READY_BASE_INTERVAL", 30),
            mock.patch.object(supervisor, "READY_MAX_INTERVAL", 300),
        ):
            child = supervisor.Child("coordd", ["unused"], {}, monitor_http=True)
            process = mock.Mock(pid=999, returncode=None)
            process.poll.return_value = None
            child.process = process
            child.next_health_check = 90.0
            child.next_ready_check = 90.0

            ready_probe.side_effect = [
                (False, "http_503"),
                (False, "http_504"),
                (False, "http_503"),
                (False, "http_503"),
                (False, "http_503"),
                (False, "http_503"),
                (True, "http_200"),
            ]
            expected_times = [90.0, 120.0, 180.0, 300.0, 540.0, 840.0, 1140.0]
            for when in expected_times:
                # Poll 1s earlier to verify backoff prevents premature re-probes.
                now[0] = when - 1.0
                child.poll_and_restart()
                now[0] = when
                child.poll_and_restart()

            self.assertEqual(ready_probe.call_count, len(expected_times))
            process.terminate.assert_not_called()
            process.kill.assert_not_called()
            self.assertEqual(child.health_failures, 0)
            self.assertEqual(child.failures, 0)
            self.assertEqual(child.ready_failures, 0)
            self.assertEqual(child.next_ready_check, 1170.0)

            events = [call.args[0] for call in log.call_args_list]
            self.assertEqual(events.count("child_ready_failed"), 6)
            self.assertEqual(events.count("child_ready_recovered"), 1)
            backoffs = [
                call.kwargs["next_check_seconds"]
                for call in log.call_args_list
                if call.args[0] == "child_ready_failed"
            ]
            self.assertEqual(backoffs, [30, 60, 120, 240, 300, 300])

    def test_dispatcher_never_probes_readiness(self):
        with mock.patch.object(supervisor, "probe_http_readiness") as ready_probe:
            child = supervisor.Child("dispatcher", ["unused"], {}, monitor_http=False)
            child.process = mock.Mock(pid=1, returncode=None)
            child.process.poll.return_value = None
            child.next_ready_check = 0.0
            child.poll_and_restart()
            ready_probe.assert_not_called()


if __name__ == "__main__":
    unittest.main()
