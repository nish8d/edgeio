# Deployment guide

This guide covers:
- setting up the edgeio service on a server, in [Part 1](#part-1--set-up-the-server);
- adding edge devices to it, in [Part 2](#part-2--add-an-edge-device).

```
 edge device                               server
 ┌──────────────────────┐   Tailscale     ┌──────────────────────────────────────────────┐
 │ edgeio-agent         │ ──────────────▶ │ Kafka :9094 → worker → TimescaleDB → API      │
 │ (reads the device,   │  every 5 min    │                                  ▲            │
 │  reports health)     │                 │ dashboard :5173 ─────────────────┘            │
 └──────────────────────┘                 └──────────────────────────────────────────────┘
```

Devices register themselves. Once the server is up, adding a device only involves the device. Nothing changes on the server, and there's no list of devices to maintain. A device is identified by its Tailscale IP.

---

## Part 1 — Set up the server

### 1.1 Requirements

| | |
|---|---|
| OS | Ubuntu 22.04 or 24.04 (x86-64 or arm64) |
| Hardware | 4 cores, 8 GB RAM, 50 GB free disk is plenty for tens of devices |
| Network | Tailscale installed and joined to the tailnet the devices are on; internet access for the first build |
| Access | A user with `sudo` (only needed for 1.2) |
| Free ports | 5173 and 9094 on the Tailscale IP; 8000, 5433 and 9092 on `127.0.0.1` |

You also need a workstation with a clone of this repository, to build the release that goes onto the server.

### 1.2 Install Docker (server)

```sh
sudo apt-get update
sudo apt-get install -y docker.io docker-compose-v2 docker-buildx
sudo usermod -aG docker "$USER"
sudo systemctl enable --now docker
```

Log out and back in so the group change applies, then check:

```sh
docker version --format '{{.Server.Version}}'   # prints a version, no sudo needed
docker compose version
tailscale ip -4                                   # the server's Tailscale IP, e.g. 100.x.y.z
```

**Let services bind the Tailscale IP before it exists.** At boot Docker starts before Tailscale has its IP. Kafka (9094) and the dashboard (5173) bind that IP, so without this setting they fail with `cannot assign requested address`, and Docker never retries them. The rest of the stack comes up, but no device can report.

```sh
echo 'net.ipv4.ip_nonlocal_bind = 1' | sudo tee /etc/sysctl.d/90-edgeio.conf
sudo sysctl --system | grep nonlocal              # net.ipv4.ip_nonlocal_bind = 1
```

### 1.3 Copy the code to the server (workstation)

The server gets runtime files only. Docs, tests and development files stay out. From the repository root, on the branch you deploy from:

```sh
SERVER=user@100.x.y.z        # the server's SSH login over Tailscale

git archive --format=tar HEAD -- \
    pyproject.toml uv.lock .python-version .dockerignore \
    docker-compose.yml docker-compose.tailscale.yml docker \
    contracts/pyproject.toml contracts/edgeio_contracts \
    worker/pyproject.toml worker/edgeio_worker \
    api/pyproject.toml api/edgeio_api \
    agent/pyproject.toml agent/edgeio_agent \
    db/migrations dashboard \
    ':(exclude)dashboard/src/**/*.test.ts' ':(exclude)dashboard/src/**/*.test.tsx' \
    ':(exclude)dashboard/src/test' ':(exclude)dashboard/openapi.json' ':(exclude)**/*.md' \
  | ssh "$SERVER" 'mkdir -p ~/edgehealthledg && tar xf - -C ~/edgehealthledg'
```

`git archive` ships the **committed** state, so commit first. Uncommitted edits are not deployed.

### 1.4 Configure (server)

Create `~/edgehealthledg/.env`. Docker Compose reads it automatically. The database password is generated on the server and never leaves it.

```sh
cd ~/edgehealthledg
umask 077
TS=$(tailscale ip -4)
cat > .env <<EOF
TAILSCALE_IP=$TS
HOST_BIND=127.0.0.1
DASHBOARD_BIND=$TS
POSTGRES_PASSWORD=$(openssl rand -hex 24)
EOF
```

| Setting | Effect |
|---|---|
| `TAILSCALE_IP` | Kafka accepts devices on `TAILSCALE_IP:9094` and tells them to connect there |
| `HOST_BIND=127.0.0.1` | The database, API and Kafka's local port are reachable from the server only |
| `DASHBOARD_BIND` | The dashboard is reachable over Tailscale only |
| `POSTGRES_PASSWORD` | Hex only, because it's embedded in a connection URL |

Keep `.env` safe. Without it, the stack can't open the existing database. The template is `deploy/server/server.env.example`.

### 1.5 Start (server)

```sh
cd ~/edgehealthledg
docker compose -f docker-compose.yml -f docker-compose.tailscale.yml up -d --build
```

The first build takes a few minutes. Every service is `restart: unless-stopped`, and Docker starts at boot, so the stack comes back on its own after a reboot (as long as the `ip_nonlocal_bind` setting from 1.2 is in place). After first setup, reboot once and run 1.6 to confirm.

### 1.6 Verify

```sh
cd ~/edgehealthledg
docker compose ps                     # kafka, timescaledb, api: healthy; worker, dashboard: running;
                                      # migrate and kafka-init: exited (0)
docker compose logs migrate | tail -1 # "migrations complete"
curl -s http://127.0.0.1:8000/api/v1/healthz        # {"status":"ok","database":"ok"}
ss -tln | grep -E ':(5173|9094|8000|5433|9092) '      # 5173/9094 on the Tailscale IP, the rest on 127.0.0.1
```

From another machine on the tailnet:
- open the dashboard at `http://<server tailscale ip>:5173`, which stays empty until a device reports;
- check Kafka is reachable for devices: `nc -vz <server tailscale ip> 9094`.

### 1.7 Operate

All commands run in `~/edgehealthledg`. For stop/start, define:

```sh
alias edgeio-compose='docker compose -f docker-compose.yml -f docker-compose.tailscale.yml'
```

| Task | Command |
|---|---|
| Status | `docker compose ps` |
| Logs | `docker compose logs -f worker` (or `api`, `kafka`, …) |
| Database shell | `docker compose exec timescaledb psql -U edgeio -d edgeio` |
| Devices | `… psql … -c "SELECT device_id, hostname, status, last_seen FROM devices ORDER BY hostname, device_id"` |
| Consumer lag | `docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group edgeio-worker` |
| Stop / start | `edgeio-compose stop` / `edgeio-compose up -d` |
| Backup | `docker compose exec -T timescaledb pg_dump -U edgeio -Fc edgeio > edgeio-$(date +%F).dump` (to restore into TimescaleDB, follow Timescale's `timescaledb_pre_restore()` procedure) |

**Upgrade:** repeat 1.3 into a fresh directory, carry over `.env`, then rebuild. The data lives in Docker volumes (`edgeio_timescale-data`, `edgeio_kafka-data`), not in the code directory, and the Compose project name is fixed to `edgeio`, so swapping directories keeps everything.

```sh
# workstation: same command as 1.3, but extract into ~/edgehealthledg.new
# server:
cp ~/edgehealthledg/.env ~/edgehealthledg.new/
mv ~/edgehealthledg ~/edgehealthledg.old && mv ~/edgehealthledg.new ~/edgehealthledg
cd ~/edgehealthledg && docker compose -f docker-compose.yml -f docker-compose.tailscale.yml up -d --build
# once it's verified (1.6): rm -rf ~/edgehealthledg.old
```

Database migrations run automatically on start-up.

> **Never run `docker compose down -v`** on the server. `-v` deletes the volumes, which means all readings, devices, alerts and any readings Kafka hasn't delivered yet. A plain `down` (no `-v`) is safe.

### 1.8 Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Devices report `sent` but nothing appears | Check the worker: `docker compose logs worker`. If the consumer group shows 0 partitions (lag command above), the worker restarts itself within about 3 minutes and logs `stopping for restart`; to skip the wait, `docker compose restart worker`. |
| `9094` not reachable from devices | Started without the Tailscale override, so add `-f docker-compose.tailscale.yml`. Also check `TAILSCALE_IP` in `.env` matches `tailscale ip -4`, and any Tailscale ACLs. |
| Dashboard unreachable | `DASHBOARD_BIND` must be the server's current Tailscale IP. |
| After a reboot, `kafka` and `dashboard` show `Exited (255)`; every device goes offline | Docker started before Tailscale had its IP (`docker inspect -f '{{.State.Error}}' edgeio-kafka-1` says `cannot assign requested address`). Apply the `ip_nonlocal_bind` setting from 1.2, then recover with `edgeio-compose up -d --force-recreate kafka dashboard`. Plain `docker start` isn't enough: the failed containers lost their network, so Kafka can't resolve `kafka` and nginx can't find `api`. Devices keep their readings and send them once Kafka is back. |
| Build fails downloading packages | The server needs internet access to Docker Hub, ghcr.io, PyPI, npm and the Debian mirrors for the first build. |

---

## Part 2 — Add an edge device

### 2.1 Requirements (device)

- Linux with Docker. The user running setup must be in the `docker` group (`sudo usermod -aG docker $USER`, then log in again).
- Tailscale installed and joined to the **same tailnet** as the server.
- `git`, and internet access for the first build. It downloads the Python base image and packages.
- Linux with cgroup v2 (Ubuntu 22.04+) so host services are reported. Without it they show as `unknown`.

### 2.2 Install (device)

```sh
git clone -b devicehealth https://github.com/nish8d/edgeio.git edgehealth-src
cd edgehealth-src
./setup.sh --server <server tailscale ip>:9094
```

What `setup.sh` does:
1. Checks Docker access and that the device has a Tailscale address.
2. Creates `~/edgehealth/`:
   - `src/` holds the agent code;
   - `agent.env` holds this device's settings;
   - `VERSION` holds the installed revision;
   - `build.log` holds the output of the last image build.
3. Builds the agent image on the device.
4. Starts the `edgeio-agent` container, which restarts on failure and at boot.
5. Waits for the first reading and prints whether it was delivered.

Expected ending:

```
==> First reading delivered: {... "message": "tick", "sent": 1, "backlog": 0}

Installed edgehealth <version> for 100.a.b.c, reporting to <server>:9094 every 5 minutes.
```

### 2.3 Verify

The device appears on the dashboard within about 30 seconds of that line, under its hostname with its Tailscale IP underneath.
- **On the dashboard:** its services panel lists every container under its own name, plus `docker` and `tailscaled`.
- **On the device:** `docker logs -f edgeio-agent` prints one `tick` line every 5 minutes.

Several devices can share a hostname. Each one is still a separate entry, keyed by its Tailscale IP.

### 2.4 Options

| Flag | Effect |
|---|---|
| `--server HOST:PORT` | The server's Kafka address. Required the first time; saved afterwards. |
| `--streamer CONTAINER` | Optional. Report that container as `edge_streamer` instead of its own name. |
| `--rename NAME=KEY` | Optional, repeatable. Report container `NAME` as `KEY`. |

Every container is reported by default. The renames only change names. Re-running `./setup.sh` with new flags updates the saved settings and restarts the agent.

### 2.5 Manage a device

| Task | Command (in `edgehealth-src`) |
|---|---|
| Upgrade the agent | `git pull && ./setup.sh` |
| Point it at a different server | `./setup.sh --server <new server ip>:9094` (unsent readings are kept and go to the new server) |
| Remove the agent | `./setup.sh --uninstall` (keeps settings and unsent readings) |
| Remove everything | `./setup.sh --uninstall --purge` |

Removing the agent doesn't remove the device from the server. After 15 minutes it shows as **offline** with an `offline` alert, and its history stays.

### 2.6 What the server shows

| On the device | On the dashboard |
|---|---|
| A container crashes or keeps restarting | Status **critical**, `service_down` alert naming it; it clears when the container runs again |
| A container is stopped, even cleanly | Also **critical** (`service_down`, since it isn't running), plus a `containers_stopped` warning |
| Device off, agent stopped or no network for 15 min | Status **offline**, `offline` alert |
| Device back online | Readings saved during the outage (up to 7 days) are sent, the alert resolves |
| CPU temperature > 75 °C (critical > 85 °C) | `cpu_temp_high` |
| Disk > 85 % used (critical > 95 %) | `disk_usage_high` |
| RAM > 90 % used (warning only) | `ram_usage_high` |
| Packet loss > 2 % (critical > 10 %) | `packet_loss_high` |

### 2.7 Troubleshooting

| Message from `setup.sh` | Fix |
|---|---|
| `cannot talk to Docker as <user>` | `sudo usermod -aG docker <user>`, log out and in, re-run |
| `no Tailscale address` | `sudo tailscale up` and join the right tailnet |
| `cannot reach <server>:9094` (warning) | The server is down, or Tailscale can't reach it (ACLs, wrong tailnet). The agent still runs and sends the saved readings when the server is reachable again. |
| `image build failed` | The last 25 lines of the build are printed, and the full log is in `~/edgehealth/build.log`. Usually no internet access or DNS. The device must reach Docker Hub, ghcr.io, PyPI and `deb.debian.org`. |
| `the agent stopped` | The agent's log is printed. Usually a malformed setting in `agent.env`. |
| `could not take a reading` (warning) | The agent runs but skips readings; the reason is printed. A missing CPU temperature sensor or Tailscale address are the usual causes. |
| `first reading saved but not delivered yet` (warning) | The reading was saved on the device but the server didn't accept it yet. Check the server (1.6). |

---

## Moving devices to a new server

1. Set up the new server (Part 1).
2. On each device: `cd edgehealth-src && ./setup.sh --server <new server ip>:9094`.

History stays on the old server; new readings go to the new one.

## Security notes

- Only the dashboard (5173) and the device port (9094) are exposed, and only on the Tailscale interface. Anyone on the tailnet who can reach them can view the dashboard and register a device. Restrict this with Tailscale ACLs, because Kafka has no authentication of its own.
- The agent mounts the device's Docker socket to read container states. Docker socket access is equivalent to root, even though the agent only reads.
- Keep `.env` (server) and `~/edgehealth/agent.env` (devices) out of git.
