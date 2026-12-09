# swarm-update-notifier

Small Docker Swarm service-update notifier for Telegram.

It listens to Docker Engine `service update` events on a Swarm manager, waits for the Swarm update to reach a terminal state, compares the previous and current service image, and sends a single Telegram message.

## Behavior

- Initial startup creates a baseline and sends no notifications.
- By default the provided stack only watches services with the service label `swarm.notify=true`.
- By default only image changes trigger notifications (`NOTIFY_IMAGE_ONLY=true`).
- State is persisted in `/data/state.json` so a notifier restart can detect an update it missed while restarting.
- Up to `MAX_WORKERS` services (default `4`) are processed concurrently. Events for the same service are coalesced and processed serially.
- Every `RECONCILE_INTERVAL` seconds (default `60`), the notifier checks service versions and retries pending deliveries, even if the event stream missed an event.
- Notifications are saved to a persistent outbox before sending and acknowledged only after Telegram accepts them. Delivery is at least once: a crash or network timeout after Telegram accepts a message can cause a duplicate.
- Rapid consecutive deployments can be coalesced to the latest inspected service state; this is not a deployment audit log.
- Success: `UpdateStatus.State=completed`.
- Failure/rollback states are also reported.

## Add notification label to a service

The label must be a **Swarm service label**, therefore put it under `deploy.labels`:

```yaml
services:
  app:
    image: example/app:latest@sha256:...
    deploy:
      labels:
        swarm.notify: "true"
```

## Telegram secret

Create a Swarm secret named `telegram_bot_token` containing only the bot token.

CLI example:

```sh
printf '%s' '123456:ABC...' | docker secret create telegram_bot_token -
```

Set `TELEGRAM_CHAT_ID` as a Portainer stack environment variable.

## Deployment

Build/publish the image through the included GitHub Actions workflow, then deploy `stacks/notifier/compose.yml` from Portainer GitOps.

For a private GHCR package, configure GHCR credentials in Portainer so the Swarm manager can resolve/pull the image. Alternatively make the package public.

## Persistence and checks

The state volume must remain available on the manager running the notifier. The provided named volume is local to each node: rescheduling to another manager creates a new baseline unless shared storage is configured. Keep one notifier replica per state file.

Run the regression tests locally with:

```sh
python3 -m unittest discover -s tools/swarm-update-notifier -v
```

The build workflow runs these tests before publishing the image. Tests use mocked Docker/Telegram APIs; live Swarm deployment and delivery are not covered.

## Security

Access to `/var/run/docker.sock` is effectively root-equivalent access to the Docker host/Swarm. The notifier only performs GET requests, but the socket itself cannot enforce read-only API access. For stronger isolation, place a Docker socket proxy in front of it and allow only GET access to events/services/tasks/nodes.

The provided stack makes the container filesystem and socket mount read-only; `/data` remains writable. A read-only socket mount does **not** prevent write requests to the Docker API. Direct socket access remains the main security risk; enforcing an API allowlist requires a proxy or Docker authorization policy.

Only service labels (`deploy.labels`) control opt-in; container labels cannot override them. Telegram fields are escaped and length-limited, redirects are rejected, and send errors log only HTTP status or exception type to avoid exposing the token embedded in the request URL. State files are written atomically with mode `0600`; they can contain notification text and task errors, so protect the state volume too.
