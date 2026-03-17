# Contentful Data Platform POC

Proof-of-concept demonstrating core data platform engineering skills aligned with Contentful's Core Data Team requirements: data orchestration, pipeline automation, IaC, streaming processing, and Kubernetes observability.

## Architecture

```
┌────────────────────────────────────────────────────────────┐
│                   Contentful Data Platform                  │
├──────────────┬──────────────┬──────────────┬───────────────┤
│    Data      │   Pipeline   │    IaC       │   Streaming   │
│Orchestration │  Automation  │  Platform    │   Processor   │
│  (Airflow)   │   (ETL)      │ (Terraform)  │(Kafka/Kinesis)│
└──────┬───────┴──────┬───────┴──────┬───────┴──────┬────────┘
       │              │              │              │
       └──────────────┴──────┬───────┘──────────────┘
                             │
                    ┌────────┴────────┐
                    │Platform Monitor │
                    │(K8s Observ.)    │
                    └─────────────────┘
```

## Modules

| Module | Description | Key Technologies |
|--------|-------------|-----------------|
| `data_orchestration.py` | DAG-based task orchestration with retry logic | Airflow patterns, Python |
| `pipeline_automation.py` | ETL pipelines with monitoring and alerting | Extract/Transform/Load |
| `iac_platform.py` | Terraform/Terragrunt module registry and state tracking | HCL generation, IaC |
| `streaming_processor.py` | Event-driven streaming with consumer groups | Kafka/Kinesis/SQS patterns |
| `platform_monitor.py` | Kubernetes cluster health monitoring and alerting | K8s observability |

## Quick Start

```bash
pip install -r requirements.txt
pytest -q
```

## Test Coverage

- `tests/test_data_orchestration.py` — DAG execution, retry logic, dependency ordering
- `tests/test_pipeline_automation.py` — ETL pipeline, metrics, alerting
- `tests/test_iac_platform.py` — Terraform modules, Terragrunt config, state tracking
- `tests/test_streaming_processor.py` — Broker, consumers, windowing, DLQ
- `tests/test_platform_monitor.py` — Pod health, node metrics, alert firing

## Key Design Decisions

- **DAG orchestration**: topological sort ensures correct execution order, failed upstream tasks auto-skip downstream work
- **Retry logic**: configurable per-task with exponential-friendly delay parameter
- **IaC**: HCL generation with Terragrunt DRY config, state tracking with checksum for drift detection
- **Streaming**: offset-based consumer groups with lag tracking and dead-letter queue for failed events
- **Monitoring**: threshold-based alerts for pod health, CPU saturation, and memory pressure
