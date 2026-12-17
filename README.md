# Libre Relay dashboard

Read-only Nginx dashboard and host-side collector for Libre Relay and optional
Stratum pool metrics.

## License and attribution

Copyright (c) 2026 Sven Hotzkow. The dashboard frontend, collector, Compose
file, and service/timer examples in this repository are licensed under the PolyForm Noncommercial License 1.0.0 in
`LICENSE`.

## Run the dashboard container

The Nginx container is unprivileged, read-only, and receives no Docker socket
or RPC credentials. By default it binds to `127.0.0.1:8083`; do not expose this
unauthenticated dashboard publicly.

```sh
docker compose up -d
```

## Configure the collector

The collector runs on the Docker host. It reads node data through `docker exec`,
disk usage from the configured data path, and optional Stratum APIs/metrics.
It writes `www/status.json`, which is ignored by Git because it can contain
live pool and miner/worker telemetry.

Copy `collector.env.example` to
`~/.config/libre-relay-dashboard/collector.env`, adapt paths, container names,
metrics/API URLs, and advertised endpoints, then install the included service
and timer in `~/.config/systemd/user/`:

```sh
systemctl --user daemon-reload
systemctl --user enable --now libre-relay-dashboard-collector.timer
```

The collector account needs Docker access and access to the configured node
data directory. The web container itself has neither.

## Measurement limits

Hashrate values are share/channel/telemetry estimates, not independent ASIC
measurements. Bitcoin network hashrate is an estimate based on recent blocks,
not the Libre Relay node's own hashrate.
