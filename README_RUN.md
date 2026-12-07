# How to run the project

Only the commands and the steps. Run everything from the project root (the folder that has `docker-compose.yml`).

## Requirements

- Docker Desktop (or Docker Engine) running, with `docker compose`
- About 8 GB of free RAM
- Internet access (NiFi reads the GitHub API)
- On Windows: use WSL or Git Bash

## Option 1 - one command (recommended)

```bash
bash start_all.sh
```

It prepares the folders, cleans the old run, builds and starts everything, waits for NiFi, Spark and Superset, and shows the Spark report at the end.

| Option | Meaning |
|---|---|
| `bash start_all.sh --keep` | Start again and keep the old data |
| `bash start_all.sh --no-logs` | Do not follow the Spark console at the end |

## Option 2 - step by step

```bash
# 1. prepare folders
mkdir -p data/input data/recorded data/output checkpoints nifi/flow-export
chmod -R 777 data checkpoints nifi/flow-export

# 2. clean the old run (deletes Kafka, NiFi, Spark state)
docker compose down -v
rm -rf checkpoints/*

# 3. build and start everything
docker compose up -d --build

# 4. watch the Spark console (first report after about 20 seconds)
docker compose logs -f --tail=0 spark
```

NiFi needs 3 to 5 minutes to start. The flow (NiFi) and the dashboard (Superset) are created automatically.

## Check that everything works

```bash
docker compose ps                               # services are Up
docker compose logs nifi-deployer | tail -5     # ends with: Done. Open NiFi
docker compose logs superset-setup | tail -5    # ends with: DONE. Open your dashboard
ls data/recorded                                # raw GitHub files appear (every 2 min)
```

## Open the tools

| Tool | URL | Login |
|---|---|---|
| NiFi | http://localhost:8080/nifi | none |
| Superset dashboard | http://localhost:8088/superset/dashboard/github-star-rush/ | `admin` / `admin` |
| Spark UI | http://localhost:4040 | none |

## Daily commands

```bash
docker compose down                       # stop (keeps the data)
docker compose up -d                      # start again
docker compose logs -f --tail=0 spark     # Spark console
docker compose logs -f nifi-deployer      # NiFi flow builder
docker compose ps                         # status of all services
```

## After you change something

| What you changed | Command |
|---|---|
| Spark code or `.env` | `docker compose up -d spark` |
| `superset_config.py` | `docker compose up -d --build superset` then the next line |
| `create_dashboard.py` | `docker compose run --rm superset-setup` |
| `deploy_flow.py` (NiFi flow) | `docker compose down -v` then `docker compose up -d --build` |

## Replay saved GitHub data

```bash
cp data/recorded/*.json data/input/
```
(NiFi reads the files and deletes them from `data/input`.)

## Use only saved files (no internet)

In `.env` set `LIVE_SOURCE=off`, then a clean start:
```bash
docker compose down -v
docker compose up -d --build
```

## Reset everything

```bash
docker compose down -v
rm -rf checkpoints/*
```

## If something does not work

```bash
docker compose ps                         # which service is not Up?
docker compose logs --tail=50 <service>   # service: nifi, kafka, spark, superset, nifi-deployer, superset-setup
```

| Problem | Fix |
|---|---|
| NiFi page does not open | Wait 3-5 minutes after the start |
| Dashboard is empty | Wait 1-2 minutes, then refresh the page |
| `data/input` is empty | Normal. NiFi reads GitHub directly. |
| Permission errors on `data` | `chmod -R 777 data checkpoints nifi/flow-export` |
| Port already in use (8080, 8088, 4040, 10000) | Stop the program that uses it, or change the port in `docker-compose.yml` |
