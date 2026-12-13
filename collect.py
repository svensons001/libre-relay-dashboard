#!/usr/bin/env python3
"""Read-only collector for the Libre Relay node and its isolated Stratum route."""
import concurrent.futures
import datetime
import json
import re
import os
import shutil
import subprocess
import tempfile
import urllib.request

ROOT = os.environ.get("DASHBOARD_ROOT", os.path.join(os.path.dirname(__file__), "www"))
OUT = os.path.join(ROOT, "status.json")
DATA = os.environ.get("LIBRE_RELAY_DATA", "/var/lib/libre-relay")
RELAY_CONTAINER = os.environ.get("LIBRE_RELAY_CONTAINER", "libre-relay")
POOL_CONTAINER = os.environ.get("STRATUM_POOL_CONTAINER", "pool_sv2")
TRANSLATOR_CONTAINER = os.environ.get("STRATUM_TRANSLATOR_CONTAINER", "sv2-translator")
SV2_METRICS_URL = os.environ.get("SV2_METRICS_URL", "http://127.0.0.1:9090")
SV1_METRICS_URL = os.environ.get("SV1_METRICS_URL", "http://127.0.0.1:9092")
JDC_METRICS_URL = os.environ.get("JDC_METRICS_URL", "http://127.0.0.1:9091")
SV2_POOL_API_URL = os.environ.get("SV2_POOL_API_URL", "http://127.0.0.1:9090")
SV1_API_URL = os.environ.get("SV1_API_URL", "http://127.0.0.1:9092")
SV2_SOCKET_DESTINATION = os.environ.get("SV2_SOCKET_DESTINATION", "/root/.bitcoin/node.sock")
LIBRE_RELAY_SOCKET_PATH = os.environ.get("LIBRE_RELAY_SOCKET_PATH", os.path.join(DATA, "node.sock"))
BITCOIN_CORE_SOCKET_PATH = os.environ.get("BITCOIN_CORE_SOCKET_PATH", "/var/lib/bitcoin/node.sock")
SV2_ADVERTISED_ENDPOINT = os.environ.get("SV2_ADVERTISED_ENDPOINT", "localhost:3333")
SV1_ADVERTISED_ENDPOINT = os.environ.get("SV1_ADVERTISED_ENDPOINT", "localhost:34255")
MAX_POINTS = 2016  # one-minute samples, up to 7 days


def command(argv, timeout=12):
    result = subprocess.run(argv, check=True, capture_output=True, text=True, timeout=timeout)
    return result.stdout.strip()


def rpc(method):
    raw = command(["docker", "exec", RELAY_CONTAINER, "bitcoin-cli", "-datadir=/data/.bitcoin", method])
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return int(raw)


def prometheus_gauge(port, metric):
    try:
        with urllib.request.urlopen(f"{(SV1_METRICS_URL if port == 9092 else SV2_METRICS_URL).rstrip('/')}/metrics", timeout=5) as response:
            body = response.read(2_000_000).decode("utf-8", errors="replace")
        values = []
        for line in body.splitlines():
            if not line or line.startswith("#"):
                continue
            sample, _, value = line.rpartition(" ")
            sample_name = sample.split("{", 1)[0]
            if sample_name == metric:
                try:
                    values.append(float(value))
                except ValueError:
                    pass
        return sum(values) if values else None
    except Exception:
        return None


def monitoring_json(port, path):
    with urllib.request.urlopen(f"{(SV1_API_URL if port == 9092 else SV2_POOL_API_URL).rstrip('/')}{path}", timeout=5) as response:
        return json.loads(response.read(2_000_000).decode("utf-8"))


def nonnegative_count(value):
    try:
        return max(0, int(value))
    except (TypeError, ValueError, OverflowError):
        return 0


def stable_online_hashrate():
    sv1_ok = sv2_ok = jdc_ok = False
    sv1_clients = sv2_clients = sv1_stable = sv1_warming = sv2_stable = sv2_warming = 0
    sv1_hps = sv2_hps = jdc_hps = reported_hps = 0.0
    jdc_clients = jdc_channels = 0
    reported_miners = 0
    direct_miners = []
    try:
        data = monitoring_json(9092, "/api/v1/sv1/clients?limit=100")
        sv1_ok = True
        items = data.get("items", [])
        sv1_clients = len(items)
        for client in items:
            rate = client.get("hashrate")
            if isinstance(rate, (int, float)):
                if client.get("stable_hashrate") is True:
                    sv1_hps += max(0.0, float(rate))
                    sv1_stable += 1
                else:
                    sv1_warming += 1
            telemetry = client.get("miner_telemetry") or {}
            device_rate = telemetry.get("reported_hashrate_hs")
            if isinstance(device_rate, (int, float)) and device_rate > 0:
                reported_hps += float(device_rate)
                reported_miners += 1
    except Exception:
        pass

    try:
        page_size = 100
        first_page = monitoring_json(9090, f"/api/v1/clients?limit={page_size}&offset=0")
        clients = list(first_page.get("items", []))
        total = int(first_page.get("total", len(clients)))
        for offset in range(page_size, total, page_size):
            page = monitoring_json(9090, f"/api/v1/clients?limit={page_size}&offset={offset}")
            clients.extend(page.get("items", []))
        pool_clients = [client for client in clients if client.get("client_kind") != "translator_proxy"]

        def channel_details(client):
            return monitoring_json(9090, f"/api/v1/clients/{client['client_id']}/channels?limit=100")

        sv2_ok = True
        with concurrent.futures.ThreadPoolExecutor(max_workers=24) as executor:
            futures = [(client, executor.submit(channel_details, client)) for client in pool_clients]
            for client, future in futures:
                try:
                    details = future.result()
                except Exception:
                    sv2_ok = False
                    client_id = client.get("client_id")
                    direct_miners.append({
                        "client_id": client_id,
                        "worker": f"Client #{client_id} · Details nicht erreichbar",
                        "channel_count": 0,
                        "stable_channels": 0,
                        "warming_channels": 0,
                        "hashrate_hps": 0,
                        "nominal_hashrate_hps": 0,
                        "shares_accepted": 0,
                        "shares_rejected": 0,
                        "details_ok": False,
                    })
                    continue
                channels = details.get("extended_channels", []) + details.get("standard_channels", [])
                if channels:
                    sv2_clients += 1
                client_rates = []
                stable_channels = 0
                warming_channels = 0
                workers = set()
                accepted = rejected = 0
                for channel in channels:
                    worker = channel.get("user_identity")
                    if isinstance(worker, str) and worker.strip():
                        workers.add(worker.strip()[:256])
                    rate = channel.get("nominal_hashrate")
                    if isinstance(rate, (int, float)):
                        rate = max(0.0, float(rate))
                        stable = channel.get("stable_hashrate") is True
                        client_rates.append((rate, stable))
                        if stable:
                            sv2_hps += rate
                            sv2_stable += 1
                            stable_channels += 1
                        else:
                            sv2_warming += 1
                            warming_channels += 1
                    accepted += nonnegative_count(channel.get("shares_accepted"))
                    rejected += nonnegative_count(channel.get("shares_rejected"))
                stable_rate = sum(rate for rate, stable in client_rates if stable)
                nominal_rate = sum(rate for rate, _ in client_rates)
                client_id = client.get("client_id")
                direct_miners.append({
                    "client_id": client_id,
                    "worker": ", ".join(sorted(workers, key=str.casefold)) or f"Client #{client_id}",
                    "channel_count": len(channels),
                    "stable_channels": stable_channels,
                    "warming_channels": warming_channels,
                    "hashrate_hps": stable_rate,
                    "nominal_hashrate_hps": nominal_rate,
                    "shares_accepted": accepted,
                    "shares_rejected": rejected,
                    "details_ok": True,
                })
    except Exception:
        pass

    try:
        with urllib.request.urlopen(JDC_METRICS_URL.rstrip("/") + "/metrics", timeout=5) as response:
            body = response.read(2_000_000).decode("utf-8", errors="replace")
        client_ids = set()
        for line in body.splitlines():
            if not line.startswith("sv2_client_channel_hashrate{"):
                continue
            sample, _, raw_value = line.rpartition(" ")
            try:
                rate = max(0.0, float(raw_value))
            except ValueError:
                continue
            labels = dict(re.findall(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"', sample))
            if "client_id" in labels:
                client_ids.add(labels["client_id"])
            jdc_hps += rate
            jdc_channels += 1
        jdc_clients = len(client_ids)
        jdc_ok = True
    except Exception:
        pass

    return {
        "online_hps": (sv1_hps + sv2_hps + jdc_hps) if (sv1_ok or sv2_ok or jdc_ok) else None,
        "sv1_online_hps": sv1_hps if sv1_ok else None,
        "sv1_clients": sv1_clients if sv1_ok else None,
        "sv1_stable_clients": sv1_stable if sv1_ok else None,
        "sv1_warming_clients": sv1_warming if sv1_ok else None,
        "sv2_online_hps": (sv2_hps + jdc_hps) if (sv2_ok or jdc_ok) else None,
        "sv2_clients": (sv2_clients + jdc_clients) if (sv2_ok or jdc_ok) else None,
        "direct_online_hps": sv2_hps if sv2_ok else None,
        "direct_clients": len(direct_miners) if sv2_ok else None,
        "direct_data_complete": sv2_ok,
        "direct_stable_channels": sv2_stable if sv2_ok else None,
        "direct_warming_channels": sv2_warming if sv2_ok else None,
        "direct_miners": sorted(direct_miners, key=lambda item: str(item["worker"]).casefold()),
        "sv2_stable_channels": sv2_stable if sv2_ok else None,
        "sv2_warming_channels": sv2_warming if sv2_ok else None,
        "jdc_online_hps": jdc_hps if jdc_ok else None,
        "jdc_clients": jdc_clients if jdc_ok else None,
        "jdc_channels": jdc_channels if jdc_ok else None,
        "reported_hps": reported_hps if reported_miners else None,
        "reported_miners": reported_miners,
        "data_complete": sv1_ok and sv2_ok and jdc_ok,
        "method": "SV1 stable vardiff rates, direct SV2 pool rates, plus JDC per-channel hashrate gauges; Miner hardware telemetry shown separately.",
    }


def service(name):
    try:
        state = command(["docker", "inspect", "--format", "{{.State.Status}}", name])
        bindings = json.loads(command(["docker", "inspect", "--format", "{{json .NetworkSettings.Ports}}", name]))
        published = {}
        for container_port, rows in (bindings or {}).items():
            if rows:
                published[container_port] = [row.get("HostIp", "") + ":" + row.get("HostPort", "") for row in rows]
        return {"state": state, "published_ports": published}
    except Exception:
        return {"state": "unavailable", "published_ports": {}}


def main():
    now = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    payload = {"generated_at": now, "collection_ok": False, "node": None, "disk": None, "route": None, "history": []}
    errors = []
    try:
        chain = rpc("getblockchaininfo")
        network = rpc("getnetworkinfo")
        mempool = rpc("getmempoolinfo")
        uptime = rpc("uptime")
        network_hashrate = rpc("getnetworkhashps")
        payload["node"] = {
            "chain": chain.get("chain"),
            "blocks": chain.get("blocks"),
            "headers": chain.get("headers"),
            "initial_block_download": chain.get("initialblockdownload"),
            "verification_progress": chain.get("verificationprogress"),
            "best_block_hash": chain.get("bestblockhash"),
            "block_time": chain.get("time"),
            "pruned": chain.get("pruned"),
            "prune_height": chain.get("pruneheight"),
            "prune_target_bytes": chain.get("prune_target_size"),
            "size_on_disk_bytes": chain.get("size_on_disk"),
            "warnings": chain.get("warnings", []),
            "version": network.get("subversion", "").strip("/"),
            "peer_count": network.get("connections"),
            "incoming_peers": network.get("connections_in"),
            "outgoing_peers": network.get("connections_out"),
            "relay_fee_sat_vb": round(network.get("relayfee", 0) * 100000, 4),
            "mempool_transactions": mempool.get("size"),
            "mempool_bytes": mempool.get("bytes"),
            "mempool_usage_bytes": mempool.get("usage"),
            "mempool_max_bytes": mempool.get("maxmempool"),
            "mempool_min_fee_sat_vb": round(mempool.get("mempoolminfee", 0) * 100000, 4),
            "uptime_seconds": uptime,
            "network_hashrate_hps": network_hashrate,
            "network_hashrate_method": "Libre Relay getnetworkhashps; estimated from recent network blocks, not measured by this node.",
        }
    except Exception as exc:
        errors.append("Node-Abfrage fehlgeschlagen: " + str(exc)[:240])

    try:
        disk = shutil.disk_usage(DATA)
        payload["disk"] = {"total_bytes": disk.total, "used_bytes": disk.used, "free_bytes": disk.free}
    except Exception as exc:
        errors.append("Datenträger-Abfrage fehlgeschlagen: " + str(exc)[:180])

    pool = service(POOL_CONTAINER)
    translator = service(TRANSLATOR_CONTAINER)
    sv1_nominal = prometheus_gauge(9092, "sv1_hashrate_total")
    sv2_nominal = prometheus_gauge(9090, "sv2_client_hashrate_total")
    hashrate = stable_online_hashrate()
    hashrate["nominal_hps"] = sum(v for v in (sv1_nominal, sv2_nominal) if v is not None) if (sv1_nominal is not None or sv2_nominal is not None) else None
    try:
        source = command(["docker", "inspect", "--format", '{{range .Mounts}}{{if eq .Destination "' + SV2_SOCKET_DESTINATION + '"}}{{.Source}}{{end}}{{end}}', POOL_CONTAINER])
    except Exception:
        source = ""
    if source == LIBRE_RELAY_SOCKET_PATH:
        active_source = "Libre Relay"
    elif source == BITCOIN_CORE_SOCKET_PATH:
        active_source = "Bitcoin Core"
    else:
        active_source = "Quelle unbekannt"
    payload["hashrate"] = hashrate
    payload["route"] = {
        "pool": pool,
        "translator": translator,
        "active_template_source": active_source,
        "bitcoin_socket_source": source,
        "sv2_lan_endpoint": SV2_ADVERTISED_ENDPOINT,
        "sv1_lan_endpoint": SV1_ADVERTISED_ENDPOINT,
        "note": "Online-Rate bezieht auch die SV2-JDC-Kanäle ein; Miner-Hardware-Telemetrie wird separat ausgewiesen, falls vorhanden."
    }

    old = {}
    try:
        with open(OUT, "r", encoding="utf-8") as f:
            old = json.load(f)
    except (OSError, ValueError):
        pass
    payload["history"] = old.get("history", [])[-MAX_POINTS:]
    if payload["node"]:
        payload["history"].append({
            "at": now,
            "blocks": payload["node"]["blocks"],
            "verification_progress": payload["node"]["verification_progress"],
            "peers": payload["node"]["peer_count"],
            "mempool_transactions": payload["node"]["mempool_transactions"],
            "disk_used_bytes": (payload["disk"] or {}).get("used_bytes"),
            "hashrate_hps": hashrate["online_hps"],
        })
        payload["history"] = payload["history"][-MAX_POINTS:]
    payload["collection_ok"] = not errors and payload["node"] is not None and payload["disk"] is not None
    payload["errors"] = errors

    os.makedirs(ROOT, exist_ok=True)
    fd, temp_path = tempfile.mkstemp(prefix=".status-", dir=ROOT, text=True)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, separators=(",", ":"))
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.chmod(temp_path, 0o644)
        os.replace(temp_path, OUT)
    finally:
        if os.path.exists(temp_path):
            os.unlink(temp_path)


if __name__ == "__main__":
    main()
