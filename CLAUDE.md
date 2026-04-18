# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Sentinel Agents is a fully automated incident triage pipeline that processes Dynatrace alerts through 7 specialized FastAPI microservices, enriches them via Splunk/ServiceNow/PagerDuty/Confluence/GitLab integrations, and completes end-to-end incident management in under 60 seconds.

## Commands

### Start Full Stack
```bash
docker compose up -d
docker compose logs -f
docker compose down
```

### Run Individual Agent (Dev)
```bash
cd agents/agent1
pip install -r ../requirements.txt
export PYTHONPATH=$(pwd)/../..
uvicorn main:app --reload --port 8001
```

### Run Webapp (Dev)
```bash
cd webapp
npm install
npm start        # or npm run dev (nodemon)
```

### Testing
```bash
pip install -r tests/requirements.txt

pytest tests/ -v                                              # all tests (requires docker compose up)
pytest tests/test_pipeline.py::test_all_agents_healthy -v    # health check only
pytest tests/test_classification.py -v                       # Agent 2 classification logic
pytest tests/test_rca_scoring.py -v                          # Agent 7 RCA scoring
```

### Fire a Test Alert
```bash
./scripts/test_alert.sh payment-service
```

## Architecture

### Pipeline Flow
```
Dynatrace Webhook → Agent 1 → Agent 2 → Agent 3 → Agent 4 → Agent 5 → Agent 6 → Agent 7
                  (Ingest)  (Classify) (SNOW)    (PD)      (Notify)  (KB)      (RCA)
```

Each agent is an independent FastAPI service on its own port (8001–8007). Agents authenticate with the next via `X-Agent{N}-Token` headers and forward enriched events via HTTP POST.

### Agent Responsibilities

| Agent | Port | Responsibility |
|-------|------|----------------|
| Agent 1 | 8001 | Dynatrace webhook ingestion, HMAC validation, deduplication via Redis |
| Agent 2 | 8002 | Splunk log analysis, error classification (app/infra/db), SNOW category mapping |
| Agent 3 | 8003 | ServiceNow incident creation (OAuth), stores INC↔problemId in Redis |
| Agent 4 | 8004 | PagerDuty on-call resolution, patches SNOW assignment group |
| Agent 5 | 8005 | Parallel notifications (Teams, Email, PagerDuty, SMS for P1) |
| Agent 6 | 8006 | Confluence KB search (3-tier CQL), 6-factor article scoring |
| Agent 7 | 8007 | GitLab deployment correlation, RCA scoring, rollback command generation |
| Webapp  | 3000 | Node.js/Express dashboard, SSE for live pipeline visualization |

### Shared State (Redis)
- Deduplication: 8-hour TTL on active problem IDs (`REDIS_ACTIVE_PROBLEM_TTL_SECONDS`)
- Incident bindings: INC↔problemId mappings (24-hour TTL)
- Pipeline snapshots: per-run event store for dashboard queries

### Event Contract Chain (`shared/models.py`)
Each agent adds fields to the event, passing it downstream:
```
OrchestratorEvent → ClassifiedEvent → IncidentCreatedEvent → AssignedIncidentEvent
  → NotifiedIncidentEvent → KBEnrichedIncidentEvent → RCAResult
```

## Environment Setup

Copy `.env.example` to `.env` and populate:

- **Dynatrace**: `DT_API_BASE_URL`, `DT_API_TOKEN`, `DYNATRACE_WEBHOOK_SECRET`
- **Splunk**: `SPLUNK_BASE_URL`, `SPLUNK_TOKEN`
- **ServiceNow**: `SNOW_INSTANCE_URL`, `SNOW_CLIENT_ID`, `SNOW_CLIENT_SECRET`
- **PagerDuty**: `PAGERDUTY_API_KEY`, `PD_SCHEDULE_*`, `PD_ROUTING_KEY_*`
- **Confluence**: `CONFLUENCE_BASE_URL`, `CONFLUENCE_EMAIL`, `CONFLUENCE_API_TOKEN`
- **GitLab**: `GITLAB_BASE_URL`, `GITLAB_API_TOKEN`, `ENTITY_PROJECT_MAP` (JSON)
- **Notifications**: `TEAMS_WEBHOOK_*`, `EMAIL_BACKEND`, `SMS_BACKEND`
- **Inter-agent auth**: `AGENT1_SECRET` through `AGENT7_SECRET`
- **Redis**: `REDIS_URL` (default: `redis://redis:6379`)

Key tuning variables: `REGRESSION_CONFIDENCE_THRESHOLD=75.0`, `SNOW_API_TIMEOUT_SECONDS=15`, `RESOLUTION_POLL_INTERVAL_SECONDS=300`.

## Key Implementation Details

- All agents run fully async (FastAPI + asyncio); all HTTP calls use `httpx.AsyncClient`
- Splunk queries are parameterized to prevent injection
- ServiceNow uses OAuth2 client credentials; tokens are cached and refreshed
- Confluence search uses 3-tier CQL fallback: Splunk index → Dynatrace entity → keyword
- RCA scoring is a 6-factor weighted model (temporal, file match, timeline, Davis AI, confidence, metadata)
- `shared/redis_client.py` provides the async Redis pool shared by all agents
- Each agent exposes `/health` for Docker Compose health checks and the dashboard
- `pytest.ini` sets `asyncio_mode=auto` for all tests
