# AI Incident Orchestrator

Fully automated incident triage pipeline triggered by Dynatrace alerts. Seven specialized agents handle the complete lifecycle — from webhook ingestion to root cause analysis — in under 60 seconds.

## Architecture

```
Dynatrace Alert
      │
      ▼
┌─────────────────────────────────────────────────────────────┐
│                    AI Orchestrator Pipeline                  │
│                                                             │
│  Agent 1          Agent 2          Agent 3                  │
│  Alert         →  Splunk Log    →  Incident                 │
│  Ingestion        Analyzer         Creator                  │
│                                        │                    │
│  Agent 7          Agent 6          Agent 4/5                │
│  Root Cause    ←  KB              ←  Team Assignment        │
│  Analyst          Recommender        + Notifications        │
└─────────────────────────────────────────────────────────────┘
      │
      ▼
ServiceNow Incident (fully enriched, assigned, notified)
```

## Services

| Service | Port | Description |
|---|---|---|
| `agent1` | 8001 | Alert Ingestion — Dynatrace webhook entry point |
| `agent2` | 8002 | Splunk Log Analyzer — error classification |
| `agent3` | 8003 | Incident Creator — ServiceNow Table API |
| `agent4` | 8004 | Team Assignment — routing + on-call resolution |
| `agent5` | 8005 | Notification Agent — Teams/Email/PagerDuty/SMS |
| `agent6` | 8006 | KB Recommender — Confluence runbook search |
| `agent7` | 8007 | Root Cause Analyst — GitLab deployment correlation |
| `webapp` | 3000 | Web UI — live pipeline dashboard |
| `redis`  | 6379 | Shared state, deduplication, incident bindings |

## Quick Start

```bash
# Copy and fill in your credentials
cp .env.example .env

# Start all services
docker compose up

# Open dashboard
open http://localhost:3000

# Send a test alert
./scripts/test_alert.sh payment-service
```

## Environment Variables

See `.env.example` for all required configuration.

## Project Structure

```
incident-orchestrator/
├── agents/
│   ├── agent1/          # Alert Ingestion
│   ├── agent2/          # Splunk Log Analyzer
│   ├── agent3/          # Incident Creator
│   ├── agent4/          # Team Assignment
│   ├── agent5/          # Notification Agent
│   ├── agent6/          # KB Recommender
│   └── agent7/          # Root Cause Analyst
├── shared/              # Shared models, Redis client, auth
├── webapp/              # React dashboard
├── docker/              # Dockerfiles
├── scripts/             # Dev utilities
├── docker-compose.yml
└── .env.example
```

## Pipeline Flow

1. **Agent 1** receives Dynatrace webhook, validates, deduplicates, enriches entity data
2. **Agent 2** queries Splunk, classifies error type (application/infrastructure/database)
3. **Agent 3** creates ServiceNow incident with full field mapping, stores INC↔problemId in Redis
4. **Agent 4** resolves on-call engineer from PagerDuty, patches SNOW with assignment group
5. **Agent 5** delivers parallel notifications (Teams, Email, PagerDuty, SMS for P1 infra)
6. **Agent 6** searches Confluence with 3-tier CQL, scores articles with 6-factor model
7. **Agent 7** correlates GitLab deployments with error onset, generates rollback command

Total pipeline time: **under 60 seconds**.
