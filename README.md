# runcloud-activity-service

Part of **RunCloud – AI Running Coach**.

Running activity ingestion (GPX/FIT/manual), storage and activity events.

## Tech
Python · FastAPI · PostgreSQL (own database: `runcloud_activity`) · Apache Kafka · Docker · AKS

## Structure
```
app/
├── main.py           # FastAPI entrypoint (to be implemented)
├── core/             # configuration, logging, security
├── api/v1/           # HTTP routers
├── models/           # SQLAlchemy models
├── schemas/          # Pydantic DTOs
├── services/         # business logic
├── repositories/     # database access
└── events/           # Kafka producers/consumers
alembic/              # database migrations
tests/                # unit and integration tests
helm/                 # Helm chart for AKS deployment
.github/workflows/    # CI/CD
```

## Messaging
Publishes to: `activity.events`
Event schemas are defined in [runcloud-infrastructure/contracts/events](https://github.com/BeFaster-MaliMedved/runcloud-infrastructure/tree/main/contracts/events).

## Status
Project structure only – implementation pending.
