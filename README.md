# AIE 335 — Git Repository Data Pipeline for Sensitive Information Exposure Analysis

**Student:** Demirhan URAY (`20240809026`)  
**Course:** AIE 335 — Data Pipelines and Infrastructure  

Daily batch ELT data pipeline that prepares GitHub commit and file-change metadata across `fastapi/fastapi`, `encode/httpx`, and `astral-sh/ruff` for downstream exposure analysis while enforcing strict data-minimization and privacy boundaries (raw `patch` text and contributor PII never leave restricted local `data/raw/` storage; cleaned DuckDB, Parquet, and star-schema marts retain only `patch_available`).

> **Scope Note:** Leak detection, credential scanning, risk scoring, dashboards, and machine learning are intentionally outside scope.

## Quickstart (Offline Clean-Clone Verification — No GitHub Token Required)

```powershell
cd project
python -m venv .venv
.\.venv\Scripts\Activate.ps1        # Linux/macOS/WSL2: source .venv/bin/activate
pip install -r requirements.txt
python -m src.config
python -m pytest -v
```

For step-by-step installation, offline fixture reproduction, live GitHub REST API runs, configuration reference, data model diagrams, quality gates, and limitations, see the complete documentation inside **`project/`**:

- **[Full Technical Documentation](project/README.md)** *(architecture diagram, setup, data model, R1–R10 traceability, AI disclosure)*
- **[CI Workflow](.github/workflows/ci.yml)** *(automated `pytest` + 8-stage offline fixture validation)*
- **[API Exploration Notes](project/docs/api_exploration.md)** *(Step 2 GitHub REST API findings)*
- **[Analytical Serving & EXPLAIN](project/docs/analytical_serving.md)** *(Step 10 SQL outputs & DuckDB query plans)*
- **[Apache Airflow Orchestration](project/docs/airflow_orchestration.md)** *(Step 11 DAG schedule, rollback & recovery tests)*
- **[Security, Privacy & Limitations](project/docs/security_and_limitations.md)** *(Step 12 R10 controls, licenses & E2E scenarios)*
- **[Demonstration Guide](project/docs/demonstration_guide.md)** *(Step 13 live walkthrough & oral defense checklist)*
