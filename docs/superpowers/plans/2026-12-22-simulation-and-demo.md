# Simulated Fleet and Demo Page Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Move the simulator and demo page from `edgeiosim` to a `simulation` branch of this repo, kept fully apart from real data.

**Architecture:** `simulator/` joins the uv workspace and publishes the same contract as the agent. A Compose
override runs it as a separate project. `site/` is static and published by GitHub Actions.

**Tech Stack:** Python 3.12, uv, Docker Compose, plain HTML/CSS/JS, Node 22 `node:test`, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-22-simulation-and-demo-design.md`

## Global Constraints

- Source: the `edgeiosim` repo, branch `demo-page`.
- Work on the `simulation` branch.
- `main` gets only the documentation change in Task 4. Never merge `simulation` into `main`.
- Don't change `contracts/`, `worker/`, `api/`, `dashboard/`, `agent/` or `db/`.
- Don't change `docker-compose.yml` or `docker-compose.tailscale.yml`.
- Compose project `edgeio-sim`; ports 127.0.0.1:5174 (dashboard), 8001 (API), 19092 (Kafka), 5434 (TimescaleDB).
- Don't touch other Compose projects on the machine.
- No push, merge, GitHub setting or archive without the user's go-ahead.

## Review Focus

1. A real stack and the simulated one run together: neither sees the other's devices.
2. The simulator runs outside Docker with no settings: it must not reach port 9092.
3. A later fix on `main` is merged into `simulation`: CI runs there, and the demo page's rule check still guards it.
4. `make down-sim`, then `make up-sim`: the simulated history is still there.
5. A visitor lands on the demo page: it is clear that the page is simulated and the project is real.

---

### Task 1: Simulator package

**Files:** create `simulator/` (copy, without caches); modify `simulator/edgeio_simulator/config.py`,
`simulator/tests/test_runtime.py`, `pyproject.toml`, `uv.lock`, `Makefile`, `.github/workflows/ci.yml`.

**Produces:** package `edgeio-simulator`, run with `python -m edgeio_simulator`; `SimulatorSettings`.

- [ ] Copy the package. Add it to the root dependencies, workspace members, uv sources, pytest `testpaths`,
  ruff `known-first-party`, and the mypy commands in the Makefile and CI. Run `uv lock`.
- [ ] Add a failing test to `test_runtime.py`, with `KAFKA_BOOTSTRAP` removed from the environment:
  `assert SimulatorSettings().kafka_bootstrap == "localhost:19092"`. Expected: FAIL, got `localhost:9092`.
- [ ] Change the default, with a comment saying why. Expected: `uv run pytest` passes, 33 simulator tests included.
- [ ] Run `make lint`. Expected: clean.
- [ ] Commit `feat(simulator): simulated device fleet`.

### Task 2: Separate simulated stack

**Files:** create `docker-compose.sim.yml`, `tests/integration/test_sim_stack.py`; modify `Makefile`, `ci.yml`.

**Produces:** `make up-sim`, `make down-sim`, `make logs-sim s=worker`, and `make -s sim-config` (the merged
configuration as JSON).

- [ ] Write `test_sim_stack.py`. It runs `make -s sim-config` with `COMPOSE_PROJECT_NAME=edgeio`,
  `HOST_BIND=0.0.0.0` and `DASHBOARD_BIND=0.0.0.0` in the environment and asserts:
  - the project is `edgeio-sim`, and every volume name and built image starts with `edgeio-sim`;
  - published ports are exactly the four above, all on `127.0.0.1`;
  - Kafka advertises `INTERNAL://kafka:29092,EXTERNAL://localhost:19092`;
  - `docker-compose.yml` alone has no `simulator` service.

  Expected: FAIL, no `sim-config` target.
- [ ] Write the override: `name: edgeio-sim`, ports with `!override`, `KAFKA_ADVERTISED_LISTENERS`, `edgeio-sim/*:dev`
  images, and the `simulator` service from `edgeiosim`'s Compose file (50 devices, 300 s).
- [ ] Add the Makefile targets, all through
  `docker compose --env-file /dev/null -p edgeio-sim -f docker-compose.yml -f docker-compose.sim.yml`.
  Expected: the test passes.
- [ ] Build the simulated images in CI's `images` job, and run CI on pushes to `simulation`.
- [ ] Live check: `make up-sim`. Expected: 50 devices at `http://localhost:8001/api/v1/devices` within 6 minutes.
  A client on the host given `localhost:19092` is told `localhost:19092`. `make down-sim` and `make up-sim` keep
  the devices.
- [ ] Commit `feat: run the platform with a simulated fleet, apart from real data`.

### Task 3: Demo page

**Files:** create `site/` (copy), `.github/workflows/pages.yml` (copy, publishing on pushes to `simulation`); modify `Makefile` (`test-site`, run by
`make test`), `ci.yml` (`site` job).

- [ ] Copy the files, targets and job. Expected: `make test-site` passes 24 tests, with no difference in the cases.
- [ ] Change only the name, addresses and links; the scene, wording and layout stay:
  - title, heading, shell line, and canonical and preview URLs become edgeio, `https://nish8d.github.io/edgeio/`;
  - the notice keeps its text and links to `https://github.com/nish8d/edgeio`;
  - the two entries become **edgeio, simulation branch** (`https://github.com/nish8d/edgeio/tree/simulation`) and
    **edgeio** (`https://github.com/nish8d/edgeio`), and the bottom bar links match.
- [ ] Remake `site/assets/og.png` with the new name.
- [ ] Check in Chrome: no errors, no sideways scrolling at 320, 360, 768 and 1280 px, keyboard use, four themes,
  JavaScript off, and no `edgeiosim` left in `site/`.
- [ ] Commit `feat(site): demo page`.

### Task 4: Documentation

**Files:** on `simulation`: `README.md`, `CLAUDE.md`. On `main-docs`, a branch from `main`: the same two files.

- [ ] `simulation` README: a first line saying this branch is the simulation and `main` is the real project; demo link at the top; "Try it with simulated devices" in the quick start with the four ports; new
  commands and folders; remove the sentence that sends readers to `edgeiosim`.
- [ ] CLAUDE.md: §1 history, §2 decisions, §3 layout, new §6a Simulator (from `edgeiosim` §6, plus the guards table),
  §12 commands and ports, §13 demo page rule, §15 status. Add the
  one-way merge rule.
- [ ] `main-docs`: replace the `edgeiosim` sentences with links to the demo page and the `simulation` branch.
- [ ] Run lint, unit, site and integration suites. Expected: all pass.
- [ ] Commit `docs: simulated fleet and demo page`.

### Task 5: Review and launch (each step below the line needs the user's go-ahead)

- [ ] One fresh reviewer for the whole branch; one fix pass.
- [ ] Portfolio, branch `edgeio-demo`: test first, then set the demo link to `https://nish8d.github.io/edgeio/`,
  keep `edgeio` as the source link, and remove the `simulation` field and its line in `cat`.

---

- [ ] Set GitHub Pages to "GitHub Actions" for `edgeio`, and allow the `simulation` branch in the `github-pages`
  environment (by default only `main` may publish).
- [ ] Push `simulation`. CI passes. Check the live page and link preview.
- [ ] Push `main-docs`, open a pull request to `main`, and merge it.
- [ ] Push the portfolio change, only once the page is live.
- [ ] `edgeiosim`: push a README note pointing to `edgeio`, then archive the repo.

## Afterwards

- After each change to `main`: merge it into `simulation`, rerun `uv lock` if it conflicts, and let CI check it.
