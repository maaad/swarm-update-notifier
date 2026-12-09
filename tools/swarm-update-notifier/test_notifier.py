import html
import io
import json
import queue
import tempfile
import threading
import unittest
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock, patch

import notifier as n


def service(image="app:new", version=2, service_id="svc"):
    return {
        "ID": service_id, "Version": {"Index": version},
        "Spec": {"Name": service_id, "Labels": {},
                 "TaskTemplate": {"ContainerSpec": {"Image": image}}},
        "UpdateStatus": {"State": "completed"},
    }


SUMMARY = {"running": 1, "desired": 1, "nodes": [], "last_error": ""}


class NotifierTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state_path = Path(tmp.name) / "state.json"
        state_patch = patch.object(n, "STATE_FILE", self.state_path)
        state_patch.start()
        self.addCleanup(state_patch.stop)

    def test_outbox_survives_failure_and_restart(self):
        current = service()
        old = n.service_checkpoint(service("app:old", 1))
        state = {"services": {"svc": old}}
        with patch.object(n, "inspect_service", return_value=current), \
             patch.object(n, "wait_for_update", return_value=("completed", "", current, SUMMARY)), \
             patch.object(n, "NOTIFY_LABEL", ""), \
             patch.object(n, "send_telegram", side_effect=RuntimeError("offline")):
            with self.assertRaises(RuntimeError):
                n.process_service_update("svc", state)
        restored = n.load_state()
        self.assertEqual(restored["services"]["svc"]["version"], 1)
        text = restored["services"]["svc"]["pending"]["text"]
        with patch.object(n, "inspect_service", return_value=current), \
             patch.object(n, "send_telegram") as send:
            n.process_service_update("svc", restored)
            n.process_service_update("svc", restored)
        send.assert_called_once_with(text)
        self.assertEqual(n.load_state()["services"]["svc"], n.service_checkpoint(current))

    def test_initial_baseline_and_existing_checkpoint_preserved(self):
        state = {"services": {}}
        with patch.object(n, "list_services", return_value=[service("app:old", 1)]):
            n.initialize_state(state)
        with patch.object(n, "list_services", return_value=[service()]):
            n.initialize_state(state)
        self.assertEqual(state["services"]["svc"]["image"], "app:old")

    def test_pending_delivery_for_removed_service_is_preserved(self):
        entry = {"version": 1, "image": "app:old", "pending": {"text": "message"}}
        state = {"services": {"svc": entry}}
        with patch.object(n, "list_services", return_value=[]):
            n.initialize_state(state)
        self.assertEqual(n.load_state()["services"]["svc"], entry)

    def test_concurrent_state_writes_are_complete(self):
        state = {"services": {}}
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(lambda i: n.remember_service(state, str(i), {"version": i}), range(40)))
        self.assertEqual(len(json.loads(self.state_path.read_text())["services"]), 40)
        self.assertEqual(self.state_path.stat().st_mode & 0o777, 0o600)

    def test_slow_service_does_not_block_another_and_events_coalesce(self):
        events = queue.Queue()
        stop = threading.Event()
        release = threading.Event()
        slow_started = threading.Event()
        fast_done = threading.Event()
        active = set()
        guard = threading.Lock()
        overlapping = []

        def process(sid, state, recovered=False):
            with guard:
                if sid in active:
                    overlapping.append(sid)
                active.add(sid)
            try:
                if sid == "slow":
                    slow_started.set()
                    release.wait(5)
                else:
                    fast_done.set()
            finally:
                with guard:
                    active.remove(sid)

        with patch.object(n, "process_service_update", side_effect=process), \
             patch.object(n, "MAX_WORKERS", 2):
            dispatcher = threading.Thread(target=n.run_updates, args=({"services": {"slow": {}}}, events, stop))
            dispatcher.start()
            try:
                self.assertTrue(slow_started.wait(3))
                for _ in range(20):
                    events.put("slow")
                events.put("fast")
                self.assertTrue(fast_done.wait(3))
            finally:
                stop.set()
                release.set()
                dispatcher.join(5)
            self.assertFalse(dispatcher.is_alive())
        self.assertEqual(overlapping, [])

    def test_periodic_reconcile_recovers_update_without_event(self):
        events = queue.Queue()
        stop = threading.Event()
        processed = threading.Event()
        state = {"services": {"svc": n.service_checkpoint(service("app:old", 1))}}
        calls = []

        def process(sid, state, recovered=False):
            calls.append(sid)
            if len(calls) >= 2:
                processed.set()
                stop.set()

        with patch.object(n, "process_service_update", side_effect=process), \
             patch.object(n, "list_services", return_value=[service()]), \
             patch.object(n, "RECONCILE_INTERVAL", 0.05):
            dispatcher = threading.Thread(target=n.run_updates, args=(state, events, stop))
            dispatcher.start()
            try:
                self.assertTrue(processed.wait(3))
            finally:
                stop.set()
                dispatcher.join(5)
            self.assertFalse(dispatcher.is_alive())
        self.assertEqual(calls, ["svc", "svc"])

    def test_transient_docker_error_is_not_service_removal(self):
        with patch.object(n, "inspect_service", side_effect=n.DockerAPIError("/services/svc", 503)):
            with self.assertRaises(n.DockerAPIError):
                n.wait_for_update("svc")
        with patch.object(n, "inspect_service", side_effect=n.DockerAPIError("/services/svc", 404)):
            self.assertEqual(n.wait_for_update("svc")[0], "removed")

    def test_event_connection_is_closed_on_handshake_failure(self):
        conn = Mock()
        conn.getresponse.side_effect = OSError("disconnected")
        with patch.object(n, "UnixHTTPConnection", return_value=conn):
            with self.assertRaises(OSError):
                n.docker_events()
        conn.close.assert_called_once()

    def test_telegram_errors_do_not_expose_token_and_redirects_are_disabled(self):
        token = "123:SECRET"
        opener = Mock()
        opener.open.side_effect = urllib.error.HTTPError(
            f"https://api.telegram.org/bot{token}/sendMessage", 403, token, {}, io.BytesIO(),
        )
        with patch.object(n, "TELEGRAM_DRY_RUN", False), \
             patch.object(n, "TELEGRAM_CHAT_ID", "123"), \
             patch.object(n, "telegram_token", return_value=token), \
             patch.object(n.urllib.request, "build_opener", return_value=opener) as build, \
             patch.object(n.time, "sleep"), self.assertLogs(n.log, level="WARNING") as logs:
            with self.assertRaises(RuntimeError) as caught:
                n.send_telegram("hello")
        self.assertNotIn(token, str(caught.exception) + " ".join(logs.output))
        handler = build.call_args.args[0]
        self.assertIsNone(handler.redirect_request(None, None, 302, "", {}, "https://elsewhere.test"))

    def test_html_fields_are_escaped_and_bounded(self):
        current = service("repo@sha256:<b>new")
        text = n.format_message("completed", "", "repo@sha256:<b>old", n.service_image(current), current, SUMMARY)
        self.assertIn("&lt;b&gt;old", text)
        self.assertNotIn("<b>new", text)
        current["Spec"]["Name"] = "😀" * 5000
        current["Spec"]["Labels"] = {"com.docker.stack.namespace": "😀" * 5000}
        current["Spec"]["TaskTemplate"]["ContainerSpec"]["Image"] = "😀" * 5000
        text = n.format_message("paused", "😀" * 5000, "x" * 5000, "y" * 5000, current,
                                {**SUMMARY, "nodes": ["😀" * 5000]})
        self.assertLess(len(html.unescape(text).encode("utf-16-le")) // 2, 4096)

    def test_container_label_cannot_override_service_opt_in(self):
        current = service()
        current["Spec"]["Labels"] = {"swarm.notify": "false"}
        current["Spec"]["TaskTemplate"]["ContainerSpec"]["Labels"] = {"swarm.notify": "true"}
        with patch.object(n, "NOTIFY_LABEL", "swarm.notify=true"):
            self.assertFalse(n.label_matches(current))

    def test_invalid_state_becomes_empty_baseline(self):
        self.state_path.write_text('{"services": []}')
        with self.assertLogs(n.log, level="WARNING"):
            self.assertEqual(n.load_state(), {"services": {}})

    def test_invalid_intervals_rejected(self):
        for value in (0, -1, float("nan"), float("inf")):
            with self.subTest(value=value), patch.object(n, "POLL_INTERVAL", value):
                with self.assertRaises(ValueError):
                    n.validate_config()


if __name__ == "__main__":
    unittest.main()
