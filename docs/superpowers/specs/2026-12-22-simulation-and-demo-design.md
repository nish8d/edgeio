# Simulated fleet and demo page in edgeio: design

Status: approved and built, 2026-12-22.

## Why

The simulator and the public demo page live in a second repo, `edgeiosim`, which copies this platform.
The copies already differ: the December fixes to offline alerts, network rates and stuck workers exist
only here. In one repo, fixes made on `main` reach the simulation with a merge.

## Goals

- `make up-sim` runs the whole platform with 50 simulated devices, next to a real stack if one is running.
- Simulated readings can never reach a real database.
- `main` stays for real edge devices only. The simulation lives on the `simulation` branch.
- The demo page is published from the `simulation` branch at `https://nish8d.github.io/edgeio/`.
- Server deployments and real devices are unaffected.

Not goals: new simulator features, a dashboard video, changes to the contract, worker, API or dashboard.

## Approaches

1. **A long-lived `simulation` branch (chosen by the user).** `main` and servers stay untouched. The cost is
   merging `main` in after each change, and visitors need a link to find the branch.
2. A folder on `main`: nothing to merge, but `main` would carry simulation code.
3. Keep two repos: no move, but every fix is made twice.

## Design

- **Branch rules:** changes flow one way, `main` into `simulation`, never back. Platform fixes are made on `main`.
  The branch mostly adds files, so merges should rarely conflict beyond `uv.lock`, the docs and the Makefile.
- **Code:** `simulator/` becomes a fifth workspace package. `site/` is the demo page. Both are copied from
  `edgeiosim`; its history stays there.
- **Stack:** `docker-compose.sim.yml` goes on top of `docker-compose.yml`, always as project `edgeio-sim`.
  It has its own containers, volumes and images. The base file never mentions the simulator, so `make up`
  and server deployments can't start it.
- **Ports,** all on 127.0.0.1: dashboard 5174, API 8001, Kafka 19092, TimescaleDB 5434.
- **Page:** stays as it is, apart from the name, addresses and links. It still says clearly that it is a simulation,
  and points to two places: the `simulation` branch and the real project on `main`.
- **`main`:** one documentation change, so its README and CLAUDE.md point to the demo and the `simulation` branch
  instead of `edgeiosim`.
- **`edgeiosim`:** gets a README note pointing here, then is archived (read-only, not deleted).

### How simulated data could reach a real database, and what stops it

| Risk | Guard |
|---|---|
| Kafka tells clients which address to use. The base file says `localhost:9092`, so a client of the simulated Kafka would be sent on to the real one. | The simulated stack advertises `localhost:19092`. |
| Running the simulator without Docker defaults to `localhost:9092`, the real stack. | Its default becomes `localhost:19092`. |
| `COMPOSE_PROJECT_NAME=edgeio` in the shell overrides the name in the file, giving the simulated stack the real volumes. | The Makefile passes `-p edgeio-sim`, which wins. |
| A server-style `.env` changes ports and the password. | The simulated stack ignores `.env` and sets its own ports. |
| The simulator is started on a server. | Servers are deployed from `main`, which doesn't contain it. |

A test checks the first four on every CI run.
