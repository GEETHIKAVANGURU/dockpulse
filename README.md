# DockPulse · Daily shipment reliability

**How many shipments left on time if a warehouse can resend or correct its dispatch log?** DockPulse turns a daily JSON Lines file into one Parquet row per facility. A reader can distinguish a completed day from a failed upload, even if both have files in storage.

**Apache Airflow 3 · PySpark 4 · Amazon S3 via boto3 · Parquet · pytest**

[Airflow DAG](dags/dispatch.py) · [Spark transformations](transform.py) · [Publication protocol](dockpulse.py) · [Failure tests](tests/test_pipeline.py) · [Optional Athena SQL](athena.sql)

## A reproducible result

The [scale check](benchmark.py) generates deterministic, synthetic dispatch records for four facilities. It checks the exact totals and reruns the same day to verify that the committed output is reused.

| Reconciliation | Rows |
|---|---:|
| Input | 116,000 |
| Malformed or invalid | 1,000 |
| Exact resends and superseded revisions | 15,000 |
| Distinct shipments | 100,000 |
| On time | 90,000 |

Twenty thousand initial records were late. Ten thousand received a correction to exactly the deadline. Taking the latest valid revision produces **90% on time**. Keeping the original versions would report 80%. These figures exercise the logic on a local Spark worker and make no claim about production throughput.

## Architecture

```mermaid
flowchart TD
    A[Daily JSONL in S3 or local storage] --> B[Airflow · fingerprint source]
    B --> C[PySpark · validate and resolve revisions]
    C --> D[Rejected JSON rows]
    C --> E[Facility Parquet totals]
    D --> F[Verify checksums and commit manifest]
    E --> F
    F --> G[Airflow · audit published day]
```

- **Incremental batches.** The UTC interval start selects one day. Shipment IDs are unique within that day. A new day never requires scanning earlier partitions.
- **Quality rules.** The highest valid revision wins. Different valid records with the same shipment and revision stop publication. Empty or entirely invalid inputs fail. A bad correction leaves the previous valid revision in effect.
- **Failure recovery.** A run writes under a unique attempt prefix. It reads the files back and verifies SHA-256 before conditionally creating a daily manifest. A retry after an interrupted write uses a new prefix. Readers must follow the manifest and ignore orphaned attempts.
- **Concurrency.** Airflow permits one active run and retries twice. A competing writer cannot overwrite the manifest. A later retry verifies the winning commit. Changed sources or corrupted outputs raise errors.

## Run without an AWS account

Use Linux, Python 3.12 and Java 21. Run from the repository root.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
unset DOCK_BUCKET
export SPARK_LOCAL_IP=127.0.0.1
python dockpulse.py seed 2026-03-01
python dockpulse.py run 2026-03-01
python dockpulse.py verify 2026-03-01
```

The six-row example produces two facilities. BOS has one on-time shipment out of two and ten late minutes. PHL has one on-time shipment out of one. The network result is **2/3**, since the facilities have different volumes. The committed file paths and checksums appear in `warehouse/commits/2026-03-01.json`.

| Command | What it checks |
|---|---|
| `python -m pytest -q` | Six tests covering Parquet values, duplicates, input drift, invalid rows, corruption, interrupted S3 writes and retries |
| `bash smoke.sh` | Runs the three Airflow tasks against a temporary Moto S3 server on loopback port 5117, then verifies the published files |
| `python benchmark.py` | Processes 116,000 rows in a temporary local directory and checks replay |

## AWS configuration

The same [storage adapter](store.py) uses Amazon S3 when `DOCK_BUCKET` is set. Use an existing private bucket and a worker role with object read and write access under `dockpulse/`. The worker also needs bucket listing permission for missing keys to return 404. Keep credentials outside the repository. AWS usage may incur charges.

```bash
export DOCK_BUCKET=your-private-bucket
export AWS_DEFAULT_REGION=us-east-1
python dockpulse.py seed 2026-03-01
python dockpulse.py run 2026-03-01
python dockpulse.py verify 2026-03-01
```

For scheduling, deploy the repository to the Airflow worker, expose the root on PYTHONPATH and point the DAG folder at `dags/`. Configure the same bucket and region on every worker. The upstream producer must supply `dockpulse/raw/YYYY-MM-DD.jsonl` before the run. Use the verified manifest’s gold path for [Athena partition registration](athena.sql).

### Input contract and limits

```json
{"shipment":"A","facility":"BOS","revision":2,"deadline":540,"dispatched":538}
```

Each line describes one same-day departure. Times are integer UTC minutes from 0 to 1439. The facility is three uppercase letters. Revisions are positive integers. Overnight departures require timestamps and a different contract.

This is a bounded batch design. The worker downloads a whole object before enforcing a 64 MiB input limit, runs Spark locally with two threads and reads back each output. A large deployment would need distributed reads, cluster execution, orphan cleanup and a versioned correction policy for closed dates. There is no automatic cleanup of failed S3 attempts.

**Verification scope.** Local PySpark and Airflow execution, synthetic inputs and emulated S3. Live AWS infrastructure and Athena execution remain unverified.
