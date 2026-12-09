#!/usr/bin/env python3
import html
import math
import queue
import threading
import http.client
import json
import logging
import os
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SOCKET_PATH = os.getenv("DOCKER_SOCKET", "/var/run/docker.sock")
STATE_FILE = Path(os.getenv("STATE_FILE", "/data/state.json"))
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
TELEGRAM_THREAD_ID = os.getenv("TELEGRAM_THREAD_ID", "").strip()
TELEGRAM_TOKEN_FILE = os.getenv("TELEGRAM_BOT_TOKEN_FILE", "/run/secrets/telegram_bot_token")
NOTIFY_LABEL = os.getenv("NOTIFY_LABEL", "").strip()
NOTIFY_IMAGE_ONLY = os.getenv("NOTIFY_IMAGE_ONLY", "true").lower() in {"1", "true", "yes", "on"}
UPDATE_TIMEOUT = int(os.getenv("UPDATE_TIMEOUT", "900"))
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "2"))
TELEGRAM_DRY_RUN = os.getenv("TELEGRAM_DRY_RUN", "false").lower() in {"1", "true", "yes", "on"}
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "4"))
RECONCILE_INTERVAL = float(os.getenv("RECONCILE_INTERVAL", "60"))
STATE_LOCK = threading.RLock()
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("swarm-update-notifier")


def validate_config():
    for name, value in (("UPDATE_TIMEOUT", UPDATE_TIMEOUT), ("POLL_INTERVAL", POLL_INTERVAL),
                        ("MAX_WORKERS", MAX_WORKERS), ("RECONCILE_INTERVAL", RECONCILE_INTERVAL)):
        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"{name} must be a finite positive number")


class DockerAPIError(RuntimeError):
    def __init__(self, path, status):
        self.status = status
        super().__init__(f"Docker API {path}: HTTP {status}")


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout=None):
        super().__init__("localhost", timeout=timeout)
        self.socket_path = socket_path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        if self.timeout is not None:
            self.sock.settimeout(self.timeout)
        self.sock.connect(self.socket_path)


def docker_get(path: str, params=None, timeout=10):
    if params:
        path = f"{path}?{urllib.parse.urlencode(params)}"
    conn = UnixHTTPConnection(SOCKET_PATH, timeout=timeout)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        data = resp.read()
        if resp.status >= 400:
            raise DockerAPIError(path, resp.status)
        if not data:
            return None
        return json.loads(data)
    finally:
        conn.close()


def docker_events(since=None):
    filters = json.dumps({"type": ["service"], "event": ["update"]}, separators=(",", ":"))
    params = {"filters": filters}
    if since is not None:
        params["since"] = str(since)
    path = "/events?" + urllib.parse.urlencode(params)
    conn = UnixHTTPConnection(SOCKET_PATH, timeout=None)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        if resp.status >= 400:
            raise DockerAPIError("/events", resp.status)
        return conn, resp
    except BaseException:
        conn.close()
        raise


def load_state():
    try:
        state = json.loads(STATE_FILE.read_text())
        services = state["services"]
        if not isinstance(services, dict) or any(
            not isinstance(entry, dict) or not isinstance(entry.get("version", 0), int)
            or not isinstance(entry.get("image", ""), str)
            for entry in services.values()
        ):
            raise ValueError("Invalid services state")
        return state
    except FileNotFoundError:
        return {"services": {}}
    except Exception as exc:
        log.warning("Cannot read state file %s: %s", STATE_FILE, exc)
        return {"services": {}}


def save_state(state):
    with STATE_LOCK:
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE_FILE.with_suffix(".tmp")
        with tmp.open("w") as handle:
            os.chmod(tmp, 0o600)
            json.dump(state, handle, indent=2, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, STATE_FILE)


def remember_service(state, service_id, entry):
    with STATE_LOCK:
        state["services"][service_id] = entry
        save_state(state)


def service_checkpoint(service):
    return {
        "name": service.get("Spec", {}).get("Name", ""),
        "image": service_image(service),
        "version": int(service.get("Version", {}).get("Index", 0)),
    }


def service_image(service):
    return (
        service.get("Spec", {})
        .get("TaskTemplate", {})
        .get("ContainerSpec", {})
        .get("Image", "")
    )


def service_labels(service):
    return service.get("Spec", {}).get("Labels", {}) or {}


def label_matches(service):
    if not NOTIFY_LABEL:
        return True
    if "=" in NOTIFY_LABEL:
        key, expected = NOTIFY_LABEL.split("=", 1)
    else:
        key, expected = NOTIFY_LABEL, "true"
    value = str(service_labels(service).get(key, ""))
    return value.lower() == expected.lower()


def inspect_service(service_id):
    return docker_get(f"/services/{urllib.parse.quote(service_id, safe='')}")


def list_services():
    return docker_get("/services") or []


def list_tasks(service_id):
    filters = json.dumps({"service": [service_id]}, separators=(",", ":"))
    return docker_get("/tasks", {"filters": filters}) or []


def node_hostname(node_id, cache):
    if not node_id:
        return None
    if node_id in cache:
        return cache[node_id]
    try:
        node = docker_get(f"/nodes/{urllib.parse.quote(node_id, safe='')}")
        hostname = node.get("Description", {}).get("Hostname") or node_id[:12]
    except Exception:
        hostname = node_id[:12]
    cache[node_id] = hostname
    return hostname


def task_summary(service_id):
    tasks = list_tasks(service_id)
    active = [t for t in tasks if t.get("DesiredState") == "running"]
    running = [t for t in active if t.get("Status", {}).get("State") == "running"]
    cache = {}
    nodes = sorted({node_hostname(t.get("NodeID"), cache) for t in running if t.get("NodeID")})
    failed = [
        t for t in tasks
        if t.get("Status", {}).get("State") in {"failed", "rejected", "orphaned"}
    ]
    last_error = ""
    if failed:
        latest = max(failed, key=lambda t: t.get("Status", {}).get("Timestamp", ""))
        last_error = latest.get("Status", {}).get("Err", "") or latest.get("Status", {}).get("Message", "")
    return {
        "running": len(running),
        "desired": len(active),
        "nodes": nodes,
        "last_error": last_error,
    }


def image_display(image):
    if "@" in image:
        base, digest = image.rsplit("@", 1)
        short = digest.split(":", 1)[-1][:12]
        return base, short
    return image, ""


def service_identity(service):
    spec = service.get("Spec", {})
    name = spec.get("Name", service.get("ID", "unknown")[:12])
    labels = spec.get("Labels", {}) or {}
    stack = labels.get("com.docker.stack.namespace", "")
    short_name = name
    if stack and name.startswith(stack + "_"):
        short_name = name[len(stack) + 1 :]
    return stack, short_name, name


def telegram_token():
    try:
        return Path(TELEGRAM_TOKEN_FILE).read_text().strip()
    except Exception as exc:
        raise RuntimeError(f"Cannot read Telegram bot token from {TELEGRAM_TOKEN_FILE}: {exc}")


def send_telegram(text):
    if TELEGRAM_DRY_RUN:
        log.info("Telegram dry-run:\n%s", text)
        return
    if not TELEGRAM_CHAT_ID:
        raise RuntimeError("TELEGRAM_CHAT_ID is required")
    token = telegram_token()
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": "true",
    }
    if TELEGRAM_THREAD_ID:
        payload["message_thread_id"] = TELEGRAM_THREAD_ID
    data = urllib.parse.urlencode(payload).encode()
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=data,
        method="POST",
    )
    # Redirects must never forward a bot token or chat content to another endpoint.
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None

    opener = urllib.request.build_opener(NoRedirect())
    last_error = "unknown error"
    for attempt in range(1, 6):
        try:
            with opener.open(req, timeout=15) as resp:
                body = json.loads(resp.read())
                if not body.get("ok"):
                    raise RuntimeError("Telegram API rejected the message")
            return
        except Exception as exc:
            # HTTP errors can contain the request URL, which embeds the secret token.
            last_error = f"HTTP {exc.code}" if isinstance(exc, urllib.error.HTTPError) else type(exc).__name__
            log.warning("Telegram send failed (%d/5): %s", attempt, last_error)
            if attempt < 5:
                time.sleep(min(2 ** attempt, 20))
    raise RuntimeError(f"Telegram send failed after retries: {last_error}") from None


TERMINAL_STATES = {"completed", "paused", "rollback_completed", "rollback_paused"}


def wait_for_update(service_id):
    deadline = time.monotonic() + UPDATE_TIMEOUT
    last_state = ""
    while time.monotonic() < deadline:
        try:
            service = inspect_service(service_id)
        except DockerAPIError as exc:
            if exc.status != 404:
                raise
            return "removed", str(exc), None, {"running": 0, "desired": 0, "nodes": [], "last_error": ""}
        update = service.get("UpdateStatus") or {}
        state = update.get("State", "")
        message = update.get("Message", "")
        if state and state != last_state:
            log.info("Service %s update state: %s", service.get("Spec", {}).get("Name"), state)
            last_state = state
        if state in TERMINAL_STATES:
            return state, message, service, task_summary(service_id)
        time.sleep(POLL_INTERVAL)
    service = inspect_service(service_id)
    update = service.get("UpdateStatus") or {}
    return "timeout", update.get("Message", ""), service, task_summary(service_id)


def message_field(value, limit=256):
    # Bound decoded UTF-16 length before escaping; never cut an HTML entity/tag.
    raw = value.encode("utf-16-le")
    if len(raw) > limit * 2:
        value = raw[: (limit - 3) * 2].decode("utf-16-le", errors="ignore") + "..."
    return html.escape(value)


def format_message(status, message, before_image, attempted_image, final_service, summary, recovered=False):
    stack, short_name, full_name = service_identity(final_service)
    final_image = service_image(final_service)
    old_base, old_digest = image_display(before_image)
    new_base, new_digest = image_display(attempted_image)

    if status == "completed":
        icon, title = "✅", "Swarm service updated"
    elif status == "rollback_completed":
        icon, title = "⚠️", "Swarm service rolled back"
    elif status in {"paused", "rollback_paused", "timeout", "removed"}:
        icon, title = "❌", "Swarm service update failed"
    else:
        icon, title = "ℹ️", "Swarm service changed"

    lines = [f"{icon} <b>{title}</b>"]
    if recovered:
        lines.append("<i>Detected after notifier restart</i>")
    lines.append("")
    if stack:
        lines.append(f"Stack: <code>{message_field(stack)}</code>")
    lines.append(f"Service: <code>{message_field(short_name)}</code>")
    if full_name != short_name:
        lines.append(f"Swarm name: <code>{message_field(full_name)}</code>")
    lines.append("")

    if before_image != attempted_image:
        if old_base == new_base and old_digest and new_digest:
            lines.append(f"Image: <code>{message_field(new_base)}</code>")
            lines.append(f"Digest: <code>{message_field(old_digest)}</code> → <code>{message_field(new_digest)}</code>")
        else:
            lines.append(f"From: <code>{message_field(before_image)}</code>")
            lines.append(f"To: <code>{message_field(attempted_image)}</code>")
    else:
        lines.append(f"Image: <code>{message_field(attempted_image)}</code>")

    if final_image != attempted_image:
        lines.append(f"Final: <code>{message_field(final_image)}</code>")

    lines.append(f"Status: <code>{message_field(status)}</code>")
    lines.append(f"Replicas: <code>{summary['running']}/{summary['desired']}</code>")
    if summary["nodes"]:
        lines.append(f"Node: <code>{message_field(', '.join(summary['nodes']))}</code>")

    detail = summary.get("last_error") or message
    if detail and status != "completed":
        lines.extend(["", f"Error: <code>{message_field(detail, 700)}</code>"])
    return "\n".join(lines)


def process_service_update(service_id, state, recovered=False):
    with STATE_LOCK:
        previous = state["services"].get(service_id)
    if previous and previous.get("pending"):
        pending = previous["pending"]
        send_telegram(pending["text"])
        remember_service(state, service_id, pending["checkpoint"])
        previous = pending["checkpoint"]

    service = inspect_service(service_id)
    checkpoint = service_checkpoint(service)
    if previous and previous.get("version", 0) >= checkpoint["version"]:
        return
    attempted_image = service_image(service)
    if not previous:
        remember_service(state, service_id, checkpoint)
        return

    before_image = previous.get("image", "")
    image_changed = bool(before_image and attempted_image and before_image != attempted_image)
    if not label_matches(service) or (NOTIFY_IMAGE_ONLY and not image_changed):
        remember_service(state, service_id, checkpoint)
        return

    status, message, final_service, summary = wait_for_update(service_id)
    if final_service is None:
        return
    text = format_message(
        status, message, before_image, attempted_image, final_service, summary, recovered=recovered,
    )
    checkpoint = service_checkpoint(final_service)
    # Persist an outbox before sending, so delivery failures survive restarts.
    remember_service(state, service_id, {
        **previous, "pending": {"text": text, "checkpoint": checkpoint},
    })
    send_telegram(text)
    remember_service(state, service_id, checkpoint)


def initialize_state(state):
    services = list_services()
    first_run = not bool(state.get("services"))
    current_ids = set()

    for service in services:
        service_id = service.get("ID")
        if not service_id:
            continue
        current_ids.add(service_id)
        if service_id not in state["services"]:
            state["services"][service_id] = service_checkpoint(service)

    # Remove services that no longer exist so the state file does not grow forever.
    for stale in set(state["services"]) - current_ids:
        if not state["services"][stale].get("pending"):
            state["services"].pop(stale, None)

    save_state(state)
    if first_run:
        log.info("Initial baseline stored for %d services; no notifications sent", len(current_ids))


def collect_events(events, stop):
    since = int(time.time())
    while not stop.is_set():
        conn = None
        try:
            conn, resp = docker_events(since=since)
            while not stop.is_set():
                line = resp.readline()
                if not line:
                    raise RuntimeError("Docker event stream closed")
                event = json.loads(line)
                since = max(since, int(event.get("time", time.time())))
                service_id = event.get("Actor", {}).get("ID") or event.get("id")
                if service_id:
                    while not stop.is_set():
                        try:
                            events.put(service_id, timeout=1)
                            break
                        except queue.Full:
                            pass
        except Exception as exc:
            log.error("Event listener error: %s; reconnecting", exc)
            stop.wait(3)
        finally:
            if conn:
                conn.close()


def run_updates(state, events, stop):
    # Only this dispatcher schedules work. Each service has at most one worker.
    pending = {}
    dirty = set(state["services"])
    recovered = set(dirty)
    next_reconcile = time.monotonic() + RECONCILE_INTERVAL
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        while not stop.is_set():
            for service_id, future in list(pending.items()):
                if future.done():
                    del pending[service_id]
                    try:
                        future.result()
                    except Exception as exc:
                        log.error("Service %s processing failed: %s", service_id, exc)
            if time.monotonic() >= next_reconcile:
                try:
                    services = list_services()
                    current_ids = {service["ID"] for service in services if service.get("ID")}
                    with STATE_LOCK:
                        pruned = False
                        for stale in set(state["services"]) - current_ids - set(pending):
                            if not state["services"][stale].get("pending"):
                                state["services"].pop(stale, None)
                                pruned = True
                        dirty.update(sid for sid, entry in state["services"].items() if entry.get("pending"))
                        for service in services:
                            sid = service.get("ID")
                            if not sid:
                                continue
                            previous = state["services"].get(sid)
                            if not previous or service_checkpoint(service)["version"] > previous.get("version", 0):
                                dirty.add(sid)
                        if pruned:
                            save_state(state)
                except Exception as exc:
                    log.error("Reconciliation failed: %s", exc)
                next_reconcile = time.monotonic() + RECONCILE_INTERVAL
            # Bound submitted futures too; repeated events coalesce in dirty.
            for service_id in list(dirty):
                if len(pending) >= MAX_WORKERS:
                    break
                if service_id in pending:
                    continue
                dirty.remove(service_id)
                pending[service_id] = pool.submit(
                    process_service_update, service_id, state, service_id in recovered,
                )
                recovered.discard(service_id)
            try:
                dirty.add(events.get(timeout=0.2))
                for _ in range(1024):
                    try:
                        dirty.add(events.get_nowait())
                    except queue.Empty:
                        break
            except queue.Empty:
                pass


def main():
    validate_config()
    if not Path(SOCKET_PATH).exists():
        raise RuntimeError(f"Docker socket not found: {SOCKET_PATH}")
    if not TELEGRAM_DRY_RUN:
        if not TELEGRAM_CHAT_ID:
            raise RuntimeError("TELEGRAM_CHAT_ID is required")
        telegram_token()

    state = load_state()
    initialize_state(state)
    events = queue.Queue(maxsize=1024)
    stop = threading.Event()
    threading.Thread(target=collect_events, args=(events, stop), daemon=True).start()
    log.info("Listening for Swarm service update events (%d workers)", MAX_WORKERS)
    try:
        run_updates(state, events, stop)
    except KeyboardInterrupt:
        stop.set()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log.critical("Fatal: %s", exc)
        sys.exit(1)
