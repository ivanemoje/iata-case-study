# IATA Data Engineer Case Study — Streaming Lakehouse

A deployable AWS streaming pipeline using **Amazon MSK, AWS Glue Streaming, Apache Iceberg, S3, Glue Data Catalog, Athena, EventBridge, Lambda, DynamoDB, SNS, and Terraform**.

Default region: `eu-central-1`.

> Cost warning: this stack creates a provisioned two-broker MSK cluster, one NAT gateway, and a continuously running Glue streaming job. Stop the streaming job and destroy the stack when testing is complete.

## Architecture

```mermaid
flowchart LR
    A[Acquire Lambda] -->|original ZIP| B[S3 archive/]
    A -->|extracted CSV| C[S3 landing/]
    A --> D[(DynamoDB state ledger)]

    C --> E[EventBridge]
    E --> F[Glue event workflow]
    F --> G[Glue batch producer]
    G -->|key: order_id| H[(Amazon MSK<br/>sales.raw.v1)]

    H --> I[Glue Streaming<br/>continuous micro-batches]
    I --> J[(Bronze Iceberg<br/>append only)]
    I --> K[S3 checkpoint]

    J --> L[Scheduled Glue silver MERGE]
    L --> M[(Silver Iceberg)]
    L --> N[(Quarantine Iceberg)]

    J --> O[Amazon Athena]
    M --> O
    N --> O

    A --> P[SNS email]
    G --> P
    L --> P
```

## Data flow

1. **Acquire and land — batch trigger**
   - Lambda streams the provider ZIP to `/tmp` and calculates SHA-256.
   - The untouched ZIP is uploaded to `archive/<checksum>/`.
   - The single CSV member is extracted and uploaded to `landing/<checksum>/`.
   - Deterministic keys and a DynamoDB checksum record make repeated acquisition idempotent.

2. **Landing to Kafka**
   - Native S3 events are routed by EventBridge directly to a Glue workflow; no trigger Lambda is used.
   - A Glue batch producer scans the ledger for `LANDED` files, reads the CSV using Spark, and publishes JSON records to `sales.raw.v1`.
   - Kafka key: `order_id`, falling back to `event_id`.
   - Producer semantics are at-least-once. `acks=all` and idempotent producer mode reduce duplicate production, but downstream deduplication is still mandatory.

3. **Kafka to bronze**
   - A continuously running Glue Streaming job consumes MSK using IAM authentication.
   - Glue checkpoints consumer progress under `checkpoints/msk-to-bronze/`.
   - Bronze is append-only and deliberately retains replays.
   - Bronze partitioning: `days(_ingested_at)`.

4. **Bronze to silver**
   - A scheduled Glue job runs every five minutes.
   - It reads only records newer than the committed DynamoDB watermark.
   - Exact replays are removed by `_event_id`.
   - Business duplicates are resolved by `order_id`, latest Kafka/ingestion timestamp wins.
   - Invalid required fields are merged into quarantine without repeatedly appending the same record.
   - Silver is maintained using Iceberg `MERGE INTO`, not table drops or full rebuilds.
   - Silver partitioning: `years(order_date)`.

5. **Serve**
   - Bronze, silver, and quarantine are Iceberg tables in the Glue Data Catalog and queryable from the configured Athena workgroup.

## Kafka design

| Decision | Choice | Why |
|---|---|---|
| Topic | `sales.raw.v1` | Versioned contract allows non-breaking migration |
| Partitions | 6 | Enough parallelism for the case study without excessive tiny partitions |
| Key | `order_id` | Preserves ordering for repeated events belonging to one order |
| Serialization | JSON | Easy to inspect in an interview; Schema Registry/Avro is the production evolution |
| Retention | 7 days | Supports short replay windows while S3 archive remains the durable source |
| Delivery | At least once | Spark retries and producer reruns can replay records; silver is idempotent |
| Offsets | Glue checkpoint | Restart resumes from committed progress; deleting the checkpoint intentionally replays |

## Partitioning

- **Bronze:** `days(_ingested_at)` supports operational and replay-window queries.
- **Silver:** `years(order_date)` fits the current 2M-row dataset. `region × year` was rejected because it creates unnecessary small partitions. Move to `months(order_date)` when sustained volume and query patterns justify it.
- **Kafka:** records are keyed by `order_id`, so all events for an order normally remain in one partition.

## Duplicate metrics

Each silver run sends these fields to SNS and logs them:

- `input_bronze_rows`
- `exact_replays_removed`
- `business_duplicates_removed`
- `invalid_rows_quarantined`
- `silver_rows_merged`
- `watermark`

## Repository

```text
.
├── glue_jobs/
│   ├── landing_to_msk.py
│   ├── msk_to_bronze.py
│   └── bronze_to_silver.py
├── lambdas/
│   └── acquire/handler.py
├── terraform/
│   ├── environments/dev/
│   └── modules/
│       ├── athena/
│       ├── eventbridge/
│       ├── glue/
│       ├── iam/
│       ├── lambda/
│       ├── msk/
│       ├── network/
│       ├── notifications/
│       └── s3/
├── tests/
├── Makefile
└── requirements-dev.txt
```

## Deploy from scratch

Prerequisites: Terraform, AWS CLI v2, Python 3, and an AWS profile with sufficient permissions.

```bash
make configure
# Edit terraform/environments/dev/terraform.tfvars

make init
make fmt
make validate
make plan
make apply
```

The generated bucket names include account ID and region. The default project name is also different from the previous batch build, preventing the account-global IAM name collisions seen with `iata-case-study-*`.

Confirm the SNS subscription email after apply, then:

```bash
source <(make env)
make start-streaming
make acquire
make watch-producer
make watch-silver
```

The streaming job must be active before or shortly after production. Kafka retains records, so starting it later still consumes from `earliest` on the first checkpoint.

Stop charges when finished:

```bash
make stop-streaming
make destroy
```

Always use `make destroy` or `terraform -chdir=terraform/environments/dev destroy`; running `terraform destroy` from the repository root uses a different/empty state.

## Athena validation

```sql
SELECT 'bronze' AS layer, count(*) AS rows
FROM iata_lake.sales_bronze
UNION ALL
SELECT 'silver', count(*)
FROM iata_lake.sales_silver
UNION ALL
SELECT 'quarantine', count(*)
FROM iata_lake.sales_quarantine;
```

```sql
SELECT order_id, count(*) AS copies
FROM iata_lake.sales_silver
GROUP BY order_id
HAVING count(*) > 1;
```

Expected result: no silver duplicates by `order_id`.

## Replay and failure behaviour

- **Acquire repeated:** checksum ledger returns `SKIPPED`; deterministic S3 keys prevent duplicate objects.
- **EventBridge duplicate:** producer workflow may run twice, but only `LANDED` records are selected. A failure after Kafka write and before ledger update may republish; this is expected at-least-once behaviour.
- **Producer retry/replay:** bronze can contain duplicates; silver removes exact and business duplicates.
- **Streaming job restart:** Glue resumes from its S3 checkpoint.
- **Intentional Kafka replay:** stop the stream, delete `checkpoints/msk-to-bronze/`, and restart. Bronze receives replayed events; silver remains idempotent.
- **Silver failure:** the watermark is updated only after Iceberg commits complete, so the next run retries the same window.

## AQE and file bloat

Adaptive Query Execution is explicitly enabled for Spark jobs, but it is not the main streaming control. Kafka partitions, `maxOffsetsPerTrigger`, micro-batch window, worker scaling, Iceberg target file size, and compaction matter more.

The tables use 256 MiB target files and Zstandard compression. A production build should also enable Glue-managed Iceberg compaction, snapshot retention, and orphan-file deletion after validating retention requirements.

## Tests

```bash
python3 -m pip install -r requirements-dev.txt
make test
```

The tests cover repository contracts, acquisition ZIP handling, direct SNS email, streaming job presence, Iceberg partitioning, `MERGE`, and duplicate metrics.

## Known shortcuts and production evolution

- The batch producer discovers work by scanning a small DynamoDB table. At larger scale, use an SQS manifest/outbox with one message per landed object.
- JSON is used for interview readability. Production should use Glue Schema Registry with Avro and compatibility rules.
- `event_id` is a content fingerprint. A production CSV parser should include a stable source row number so byte-identical legitimate rows remain distinguishable before business deduplication.
- One NAT gateway is used to keep the test deployment understandable. Production should use multi-AZ NAT or the required VPC endpoints based on resilience and cost goals.
- The case-study cluster uses small provisioned brokers because Kafka topics are managed directly through Terraform. Reassess MSK Serverless or Confluent Cloud for production economics.
- Add CloudWatch alarms for consumer lag, failed Glue runs, Kafka under-replicated partitions, and silver freshness.
