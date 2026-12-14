# Banking FX Data Pipeline

This project implements an automated, end-to-end data pipeline for collecting, validating, transforming, and storing daily foreign-exchange reference rates.

Using the [Frankfurter API](https://api.frankfurter.dev/), the pipeline retrieves EUR exchange rates against the US Dollar (USD), British Pound (GBP), and Japanese Yen (JPY).

The pipeline follows a **Medallion Architecture**, organizing data into Bronze, Silver, and Gold layers. Raw API responses are preserved in Bronze, validated and structured records are stored in Silver, and transformed datasets are generated in Gold to support currency movement analysis.

Built with Python, Polars, Prefect, and PostgreSQL (Supabase), the pipeline supports incremental data loading, retry handling, data validation, and idempotent database operations.

The workflow is orchestrated through Prefect Cloud and deployed using GitHub Actions, with automated testing, code quality checks, and dependency security auditing integrated into the deployment process.


## Architecture

The Banking FX Data Pipeline follows a Medallion Architecture, organizing exchange-rate data into Bronze, Silver, and Gold layers.

### Data Flow

1. **Data Extraction:** The pipeline retrieves daily EUR exchange rates against USD, GBP, and JPY from the Frankfurter API.

2. **Bronze Layer:** Preserves the original API response as raw JSON during local pipeline execution.

3. **Silver Layer:** Validates and structures the extracted exchange-rate records before loading them into the database.

4. **Gold Layer:** Transforms Silver data by calculating previous exchange rates, daily changes, and percentage changes for each currency pair.

5. **Data Storage:** Silver and Gold datasets are stored in Supabase PostgreSQL, with SQLite also supported for local development.

### Orchestration and Deployment

Prefect Cloud orchestrates pipeline execution through a managed work pool and a scheduled deployment.

GitHub Actions automates code quality checks, testing, dependency security auditing, and deployment registration when changes are merged into the main branch.

### Architecture Diagram

```mermaid
flowchart TD
    A[Frankfurter API] --> B[Prefect Cloud]
    B --> C[Python FX Pipeline]

    C --> D[Bronze: Raw JSON]
    C --> E[Silver: Validated Data]
    E --> F[Gold: Enriched Data]

    E --> G[(Supabase PostgreSQL)]
    F --> G

    H[GitHub Repository] --> I[GitHub Actions]
    I --> J[Automated Checks]
    J --> K[Prefect Cloud Deployment]
```

**Note:** Bronze data preservation is enabled for local execution. The cloud deployment sets `write_bronze` to `false`.



## Technology Stack and Engineering Decisions

| Technology | Purpose | Why It Was Used |
|---|---|---|
| Python | Core pipeline development | Provides the foundation for extraction, validation, transformation, and orchestration logic. |
| Frankfurter API | Data source | Provides daily foreign-exchange reference rates without requiring API authentication. |
| Polars | Data processing | Supports efficient tabular data transformations and calculations. |
| Prefect | Workflow orchestration | Manages pipeline execution, scheduling, retries, and monitoring. |
| PostgreSQL (Supabase) | Production database | Provides persistent relational storage for Silver and Gold datasets. |
| SQLite | Local database | Supports local development and testing without requiring a remote database. |
| GitHub Actions | CI/CD automation | Automates code checks, tests, dependency security audits, and deployment registration. |
| Ruff | Code quality | Performs linting and formatting checks to maintain consistent Python code. |
| Pytest | Testing | Validates pipeline functionality and helps catch regressions. |
| uv | Dependency management | Manages project dependencies and provides reproducible environments through the lockfile. |



## Key Engineering Features

### Incremental Data Loading
The pipeline uses a database watermark to determine the latest available exchange-rate records and fetch subsequent data. A three-day overlap is applied to help account for missing or delayed records.

### Data Validation
Incoming API records are validated and structured before being stored in the Silver layer. This helps maintain data quality and consistency.

### Retry Handling
The pipeline implements retry handling for temporary source errors, improving resilience when the external API experiences transient failures.

### Idempotent Database Operations
Database upserts use the date, base currency, and quote currency as a composite key. This allows the pipeline to be rerun without creating duplicate records.

### Gold Layer Rebuilding
For affected currency pairs, the Gold layer is rebuilt using the complete available Silver history. This ensures calculated fields such as previous rate, daily change, and daily percentage change remain consistent.


## Getting Started

### Prerequisites

- Python 3.12
- uv package manager
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/adobea-dev/Banking_FX_Data_Pipeline.git

cd Banking_FX_Data_Pipeline
```

### 2. Install Dependencies

```bash
uv sync --locked
```

### 3. Configure Environment Variables

Create a `.env` file using the example configuration:

```bash
cp .env.example .env
```

Configure the required environment variables in your `.env` file.

For PostgreSQL, provide your database connection URL through `DATABASE_URL`. Leave it unset to use the default local SQLite database.

Set `BRONZE_DIR` to configure where raw API responses are stored during local execution.

### 4. Run the Pipeline

```bash
uv run banking-fx-data-pipeline
```

You can also specify a date range:

```bash
uv run banking-fx-data-pipeline --start YYYY-MM-DD --end YYYY-MM-DD
```


## Testing

The project uses Pytest to validate pipeline functionality and Ruff to enforce code quality and formatting standards.

Run the test suite:

```bash
uv run --locked pytest
```

Run linting checks:

```bash
uv run --locked ruff check .
```

Verify code formatting:

```bash
uv run --locked ruff format --check .
```

Run dependency security auditing:

```bash
uv audit --locked --preview-features audit
```

## Continuous Integration and Deployment (CI/CD)

GitHub Actions automates the project's quality assurance and deployment workflow.

The CI/CD workflow is triggered when changes are pushed to the `main` branch or when a pull request targets `main`.

### Continuous Integration

Before deployment, GitHub Actions runs:

- Dependency installation using the committed lockfile.
- Ruff linting and formatting checks.
- Pytest test suite.
- Dependency vulnerability auditing.

### Continuous Deployment

Once the checks pass and changes are merged into `main`, GitHub Actions registers the corresponding code revision with Prefect Cloud.

Prefect Cloud then manages execution through the configured deployment and managed work pool.

The production deployment connects to Supabase PostgreSQL using a Prefect Secret block, keeping database credentials outside the source code.

## Project Screenshots

### Prefect Cloud Deployment
![Prefect Deployment](screenshots/prefect_deployment.png)

### Supabase Silver Layer
![Supabase Silver](screenshots/supabase_silver.png)

### Supabase Gold Layer
![Supabase Gold](screenshots/supabase_gold.png)

### GitHub Actions CI/CD
![GitHub Actions](screenshots/github-actions.png)


## Operational Runbook

### 1. Pipeline Overview

The Banking FX Data Pipeline runs through Prefect Cloud using the `daily-fx-rates` deployment.

The pipeline retrieves daily EUR exchange rates against USD, GBP, and JPY from the Frankfurter API, validates and transforms the records, and stores the resulting datasets in Supabase PostgreSQL.

The production workflow is scheduled to run automatically at **9:00 AM, Monday to Friday (Africa/Accra)**.

The pipeline uses GitHub Actions for continuous integration and deployment. Changes merged into the `main` branch are tested and automatically registered with Prefect Cloud.

### 2. Monitoring Pipeline Runs

Pipeline executions can be monitored through the Prefect Cloud dashboard.

To monitor a run:

1. Open the Prefect Cloud workspace.
2. Navigate to **Deployments**.
3. Select `daily-fx-rates`.
4. Review the flow run history and execution states.
5. Open individual runs to inspect logs and identify errors.

### 3. Failure Notifications

An automation named `Banking FX Pipeline Failure Alert` monitors the `banking-fx-pipeline` flow.

The automation triggers an email notification when a flow run enters either the **Failed** or **Crashed** state.

If a failure notification is received:

1. Open Prefect Cloud and locate the failed flow run.
2. Inspect the run logs to identify the cause of failure.
3. Determine whether the issue originates from the data source, validation logic, database connection, or pipeline execution.
4. Resolve the underlying issue.
5. Rerun the deployment and confirm that it completes successfully.

### 4. Manual Execution and Backfills

The pipeline can be triggered manually through Prefect Cloud or executed locally using the command-line interface.

**Manual execution through Prefect Cloud**

1. Open the Prefect Cloud workspace.
2. Navigate to **Deployments**.
3. Select `daily-fx-rates`.
4. Use the manual run option to trigger a new flow run.

**Running locally**

To execute the pipeline locally:

```bash
uv run banking-fx-data-pipeline
```

To process a specific date range:

```bash
uv run banking-fx-data-pipeline --start YYYY-MM-DD --end YYYY-MM-DD
```

For historical backfills, specify the required start and end dates. The pipeline uses incremental loading and idempotent database upserts to avoid duplicate records.

### 5. Schedule Management

The `daily-fx-rates` deployment is scheduled to run at 9:00 AM, Monday to Friday (Africa/Accra).

The schedule can be managed through the Prefect Cloud deployment settings.

If scheduled execution needs to be temporarily stopped, pause the deployment schedule. Resume it when normal operations can continue.

Manual runs can still be triggered when required.

### 6. Troubleshooting

Common issues and recommended actions:

| Issue | Possible Cause | Recommended Action |
|---|---|---|
| API request failure | Frankfurter API temporarily unavailable | Check API availability and retry the pipeline. |
| Validation failure | Missing, unexpected, or invalid API response fields | Inspect the flow logs and review the validation logic. |
| Database connection failure | Incorrect credentials or database connectivity issues | Verify the database connection and Prefect Secret configuration. |
| Deployment failure | Failed CI checks or deployment registration | Review the GitHub Actions logs and resolve the reported issue. |
| Missing or incomplete records | Source data gaps or interrupted execution | Review the database watermark and run a suitable historical backfill. |

### 7. Credential Management

Production database credentials are stored securely in a Prefect Secret block named `my-pipeline-database`.

Credentials must not be committed to the GitHub repository or included in source code.

If database credentials are rotated:

1. Update the value stored in the Prefect Secret block.
2. Confirm that the updated secret is available to the deployment.
3. Trigger a manual pipeline run.
4. Verify that the pipeline connects successfully and writes records to the database.

### 8. Known Limitations

- The production deployment sets `write_bronze` to `false`. Raw API responses are therefore not retained in the local Bronze storage layer during cloud execution.
- The pipeline depends on the availability and quality of data returned by the Frankfurter API.
- The Gold layer's calculated metrics depend on the historical records available in the Silver layer.

