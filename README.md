# Pharmaceutical Cold Supply Chain — DWH + BI Pipeline

Team Members: Hasnain Abbas (31593), Junaid Ahmed (30715)

**Team:** Hasnain Abbas (31593), Junaid Ahmed (30715)

An automated data-warehouse and BI pipeline for a pharmaceutical cold supply chain.
Synthetic files are generated, ingested into PostgreSQL staging (batch and streaming),
modelled into a DuckDB star schema, published to a Postgres `mart` schema, and shown in
Grafana. **Phase 1** covers the Sales & Demand Intelligence (SDI) mart.
**Milestone 2** adds repeatable refreshes with dashboards that visibly change.

## Architecture

```
 Source CSVs (7 files, 934,448 rows)            IoT stream simulator
        │                                              │ POST /api/stream/iot
        ▼                                              ▼
 dag_02_ingestion (file watcher, */5 min)      ingestion-api (FastAPI :8001)
   validate → bulk COPY                          validate → insert
        └──────────────────┬───────────────────────────┘
                           ▼
              PostgreSQL staging  (stg.*, ops.batch_ingestion_log, stg.rejected_records)
                           │
                           ▼
              dag_03_transform → DuckDB star schema (SCD2, junk + role-playing dims)
                           │
                           ▼
              dag_04_query → aggregates + 11 benchmarked queries → ops.query_log
                           │
                           ▼
              publish_p1 → Postgres mart.p1_*  (+ mart.p1_refresh_status)
                           │
                           ▼
              Grafana: 3 BI dashboards + 4 data-engineering dashboards

 dag_07_phase1_refresh chains: generate → ingest → transform → aggregate → publish → query
```

## Tech Stack

| Component | Technology |
|---|---|
| Orchestration | Apache Airflow 2.10.5 (LocalExecutor) |
| Staging / mart RDBMS | PostgreSQL 15 |
| OLAP warehouse | DuckDB 1.0.0 |
| BI | Grafana 10.4.2 (dashboards auto-provisioned) |
| Ingestion API | FastAPI + Uvicorn |
| Containers | Docker Compose (postgres, airflow-init, webserver, scheduler, ingestion-api, grafana) |
| Language | Python 3.11 (pandas 2.1.4, SQLAlchemy < 2.0) |

## Quick Start

Requirements: Docker Desktop and Git LFS (the source CSVs are stored with LFS).

```bash
git clone <repo-url> && cd pharma_sales_dwh
git lfs pull

# Airflow user id: Linux/macOS
echo "AIRFLOW_UID=$(id -u)" > .env
# Windows (cmd):  echo AIRFLOW_UID=50000> .env

# folders the pipeline writes to
mkdir -p data/landing data/archive data/rejected data/warehouse data/oversampled

docker compose up airflow-init      # wait for it to exit
docker compose up -d
```

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| Ingestion API | http://localhost:8001/health | – |

If port 3000 is taken on your machine, change `"3000:3000"` in the `grafana` service of
`docker-compose.yml` (for example to `"3001:3000"`) and open that port instead.

DAGs are created **paused**. Switch on the toggles for the DAGs you use (below).

## Load the baseline

1. In Airflow, switch on `dag_02_ingestion`.
2. Copy the 7 files from `data/source/` into `data/landing/`. `dag_02` ingests them on its
   next run (every 5 minutes), or trigger it manually. Check `ops.batch_ingestion_log`:
   7 batches, all `SUCCESS`.
3. Switch on and trigger `dag_03_transform` (9 tasks), then `dag_04_query`.
4. Publish the baseline to the mart:
   ```bash
   docker compose exec airflow-scheduler python -c "from src.transform.p1_mart import publish_p1; print(publish_p1())"
   ```
5. Verify:
   ```bash
   docker compose exec postgres psql -U airflow -d staging -c "select (select count(*) from stg.pharmacy_sales_data) sales, (select count(*) from stg.hospital_demand_data) demand, (select count(*) from ops.batch_ingestion_log) batches;"
   ```
   Expected: `500000 | 27216 | 7`. `mart.p1_refresh_status` now holds the baseline row (refresh 0).

Baseline: 500,000 sales rows, 27,216 hospital-demand rows, 934,448 staged rows in total.

## Run a refresh

1. Switch on `dag_07_phase1_refresh` and trigger it. It runs 13 tasks:
   `generate_files → ingest_to_staging → init_schema → extract_staging → dim_medicine_scd2 →
   dims_other → fact_sale → fact_demand → commit_batches → validate → build_aggregates →
   publish_mart → run_queries`.
2. Each refresh adds **25,000 sales rows** and **1,512 hospital-demand rows** (two new months for
   every hospital–medicine pair). New rows are resampled from real source rows, dates continue
   after the last date already loaded, and keys continue from the highest existing id.
3. When the DAG is green, Grafana's refresh row (see below) shows the new refresh number, and
   the dashboards update within 10 seconds.

### Streaming demo

```bash
python scripts/stream_simulator.py --url http://localhost:8001/api/stream/iot --batches 40
```

Sends 40 paced micro-batches of 100 sensor readings to the ingestion API (about 60 seconds).
Roughly 1% of readings are malformed on purpose and 3% arrive late, so the dashboard shows
quarantine and latency behaviour. Each run adds about 4,000 rows to `stg.iot_streaming_data`.

## Pipeline Flow (DAGs)

| DAG | Schedule | Purpose |
|---|---|---|
| `dag_00_hello` | manual | Environment check (Postgres + DuckDB reachable) |
| `dag_01_generate` | manual | Milestone 1 generator: synthetic data for all 7 sources (cycle 1 or 2) |
| `dag_02_ingestion` | every 5 min | File watcher → validate → bulk COPY into `stg.*` |
| `dag_03_transform` | manual | Staging → DuckDB star schema (incremental) |
| `dag_04_query` | manual | Aggregates + 11 queries (base vs optimized, 3 repeats) → `ops.query_log` |
| `dag_07_phase1_refresh` | manual | **Milestone 2** end-to-end refresh for Phase 1 |
| `dag_05_inventory_transform` | manual | **IER baseline**: staging → inventory/shipment/manufacturing facts → aggregates → publish `mart.*` → queries |
| `dag_06_phase2_refresh` | manual | **IER refresh**: generate (02/03/04) → ingest → transform → aggregate → publish → query |

## Data Warehouse Features

### Dimensional Model (Star Schema in DuckDB)

**Dimensions (9):**
- `dim_medicine` — SCD Type 2 (eff_from, eff_to, is_current, row_hash)
- `dim_hospital` — SCD Type 1
- `dim_pharmacy` — SCD Type 1
- `dim_date` — with 4 role-playing views (sales, delivery, expiry, demand_month)
- `dim_sales_channel` — derived channel_group
- `dim_customer_segment`
- `dim_payer_payment` — **Junk dimension** (payer_type × payment_method)
- `dim_sale_profile` — **Junk dimension** (return_flag × sale_status × delivery_status × rx_flag × promo)
- `dim_request_profile` — **Junk dimension** (medication_request_status × formulary_status)

**Facts (2):**
- `fact_pharmacy_sale` — Transaction fact (500K+ rows, 10 measures)
- `fact_hospital_demand` — Periodic snapshot fact (27K+ rows, 18 measures)

### Query Optimization
- Pre-aggregated tables: `agg_sale_month`, `agg_demand_month`
- Index: `idx_fact_sale_txn` on sales_transaction_id
- Base vs Optimized query variants (8 queries, 3 repeats each)
- Constellation view: `v_constellation_medicine`

### Fact Constellation (Cross-Fact Analysis)
- **C1**: Supply-Demand Gap — joins sales + demand through dim_medicine
- **C2**: Regional Inventory Intelligence — joins sales + demand through dim_pharmacy/dim_hospital regions
- **C3**: Medicine 360° View — combines revenue, margin, forecast, service level per medicine

### Published Mart (Postgres schema `mart`)

| Table | Used for |
|---|---|
| `p1_hospital` | forecast vs actual consumption, unfulfilled demand, stockouts by hospital and month |
| `p1_unfulfilled_disease` | unfulfilled demand by disease category |
| `p1_channel` | revenue and gross margin by channel and month |
| `p1_movers` | packs sold per medicine with fast/slow ranks (overall and per class) |
| `p1_monthly` | monthly net sales and margin |
| `p1_refresh_status` | one row per fact table per publish (drives the refresh row) |

## Data Oversampling

| Source | Original Rows | Per Cycle | Strategy |
|---|---|---|---|
| 01_master_data | 63 | 5 | New SKUs (C1) / Price updates triggering SCD-2 (C2) |
| 02_manufacturing | 561 | 50 | New batch orders |
| 03_delivery | 999 | 80 | New shipment lines |
| 04_warehouse | 112,184 | 5,000 | Daily inventory snapshots |
| 05_sales | 500,000 | 25,000 | New transactions |
| 06_demand | 27,216 | 1,500 | Monthly hospital demand |
| 07_iot | 293,425 | 15,000 | Sensor readings |
| **Total** | **934,448** | **46,635** | **~10% increase over 2 cycles** |

Milestone 2 refreshes (`dag_07_phase1_refresh`) add 25,000 sales rows and 1,512 hospital-demand rows each (two new months for every hospital–medicine pair); see *Run a refresh*.

## Ingestion API Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Liveness probe |
| `POST` | `/api/ingest` | Upload CSV → landing/ |
| `POST` | `/api/stream/iot` | JSON IoT readings → direct Postgres insert |
| `GET` | `/api/metrics/batch` | Batch ingestion statistics |
| `GET` | `/api/metrics/streaming` | Streaming/IoT statistics |
| `GET` | `/api/metrics/storage` | Staging table row counts |

## Grafana Dashboards

Seven dashboards in the Grafana folder **Pharma DWH**, all auto-refreshing every 10 seconds.
Every dashboard starts with a refresh row: *Refreshes since baseline*, *Last refreshed*,
*Sales records loaded* and *Hospital demand records loaded* (with the change since the
previous refresh), read from `mart.p1_refresh_status`.

| Dashboard | Question it answers | Source | Interactive |
|---|---|---|---|
| Hospital Forecast vs Actual | Are hospitals consuming what was forecast, and where is demand unfulfilled? | `mart.p1_hospital`, `mart.p1_unfulfilled_disease` | region, hospital, year, hospital metric |
| Channel Revenue & Margin | How do Retail, Hospital and E-commerce split revenue and margin? | `mart.p1_channel` | channel, year, trend metric |
| Fast vs Slow Movers | Which medicines sell fastest and slowest, and what is cold chain? | `mart.p1_movers` | therapeutic class, cold chain, medicine search |
| Batch Ingestion Operations | Are all source files loading completely and on time? | `ops.batch_ingestion_log` | source file, status, bar metric |
| Streaming Ingestion Operations | Is the stream keeping pace, fast and clean? | `ops.batch_ingestion_log` (`api_stream`), `stg.iot_streaming_data` | status, rows to show |
| Storage & Staging Health | How big is staging and how fresh is the data? | `stg.*`, `ops.batch_ingestion_log` | source stream, table, table metric |
| Analytical Query Performance | Do the optimized queries beat the base scans? | `ops.query_log`, `ops.v_query_summary` | benchmark query, optimization tier |

Dashboard JSON lives in `docker/grafana/dashboards/` and is provisioned on start-up. Edits
made in the Grafana UI are **not** saved to the repo: export the JSON and replace the file.

## Evidence

Screenshots for the milestone are in `shots/`:

* `shots/baseline/` – before any refresh
* `shots/refresh1/` – after the first run of `dag_07_phase1_refresh`
* `shots/refresh2/` – after the second run

The report describes what each dashboard shows and how the numbers change between the three states.

## Reset to the baseline

To repeat the demo, remove everything that the refreshes and stream runs added, rebuild the
warehouse and publish the baseline again:

```bash
docker compose exec postgres psql -U airflow -d staging -c "
delete from stg.master_data where _source_file ~ '(_cycle[0-9]+_|_p[12]_)';
delete from stg.manufacturing_data where _source_file ~ '(_cycle[0-9]+_|_p[12]_)';
delete from stg.manufacturer_delivery_data where _source_file ~ '(_cycle[0-9]+_|_p[12]_)';
delete from stg.warehouse_data where _source_file ~ '(_cycle[0-9]+_|_p[12]_)';
delete from stg.pharmacy_sales_data where _source_file ~ '(_cycle[0-9]+_|_p[12]_)';
delete from stg.hospital_demand_data where _source_file ~ '(_cycle[0-9]+_|_p[12]_)';
delete from stg.iot_streaming_data where _source_file ~ '(_cycle[0-9]+_|_p[12]_)' or _source_file = 'api_stream';
delete from stg.rejected_records where file_name ~ '(_cycle[0-9]+_|_p[12]_)' or file_name = 'api_stream';
delete from ops.batch_ingestion_log where file_name ~ '(_cycle[0-9]+_|_p[12]_)' or file_name = 'api_stream';
drop table if exists mart.p1_monthly, mart.p1_channel, mart.p1_movers, mart.p1_hospital,
                     mart.p1_unfulfilled_disease, mart.p1_refresh_status;
truncate ops.query_log;"
```

Then delete `data/warehouse/sdi.duckdb`, run `dag_03_transform` and `dag_04_query`, and publish
with the command from *Load the baseline* (step 4).

## Project Structure

```
pharma_sales_dwh/
├── dags/                              # Airflow DAGs
│   ├── dag_00_hello.py                # Environment validation
│   ├── dag_01_generate.py             # Data oversampling
│   ├── dag_02_ingestion.py            # File watcher + batch ingestion
│   ├── dag_03_transform.py            # Staging → DuckDB star schema
│   ├── dag_04_query.py                # Analytical + constellation queries
│   ├── dag_05_inventory_transform.py  # Phase 2 (inventory mart)
│   ├── dag_06_phase2_refresh.py       # Phase 2 refresh
│   └── dag_07_phase1_refresh.py       # Milestone 2 end-to-end Phase 1 refresh
├── src/
│   ├── generator/
│   │   ├── generate.py                # Synthetic data generation (M1, 7 files)
│   │   ├── p1_gen.py                  # Phase 1 refresh
│   │   └── inv_gen.py                 # Phase 2
│   ├── ingestion/
│   │   ├── api.py                     # FastAPI ingestion service
│   │   └── loader.py                  # CSV validation + bulk COPY loading
│   ├── transform/
│   │   ├── ddl.py                     # Star schema DDL (dims, facts, sequences)
│   │   ├── dwh.py                     # ETL: extract, SCD-2, dim/fact loading
│   │   ├── p1_mart.py                 # Publish to mart
│   │   ├── bi_sync.py
│   │   ├── inventory.py               # Phase 2
│   │   └── inv_mart.py                # Phase 2
│   └── query/
│       ├── queries.py                 # 8 OLAP + 3 constellation queries
│       ├── runner.py                  # Query execution + aggregates
│       └── logger.py                  # Performance logging to Postgres
├── scripts/
│   └── stream_simulator.py            # Paced IoT stream
├── sql/ddl_staging.sql                # Staging schema DDL
├── docker/
│   ├── postgres-init/init.sql         # Database initialization
│   └── grafana/
│       ├── provisioning/              # Datasource + dashboard provider configs
│       └── dashboards/                # The 7 dashboard JSON files
├── data/
│   ├── source/                        # 7 original CSV files (Git LFS)
│   ├── landing/                       # File watcher pickup directory
│   ├── archive/                       # Successfully ingested files
│   ├── rejected/                      # Failed ingestion files
│   ├── warehouse/
│   └── oversampled/
├── shots/                             # baseline/, refresh1/, refresh2/
├── docker-compose.yml                 # 6 services
├── Dockerfile                         # Airflow + Python deps
└── requirements.txt                   # Python dependencies
```

## Notes

* Gross margin is a flat 23.4% for every channel and medicine because of how the source data
  is built; this is not a dashboard fault.
* The streaming dashboard's *Max latency* (about 2 minutes) and *Dropped %* (above the 0.5%
  target) come from the simulator's deliberately injected late and malformed readings.
* Staging totals on the Storage dashboard include streamed events, because the stream writes
  to the same IoT staging table as the batch load.


## Phase 2 — Inventory, Expiry & Replenishment (IER) mart

**Facts:** `fact_inventory_snapshot` (daily lot snapshot, partitioned export by `year_month`),
`fact_shipment` (inbound shipment line), `fact_manufacturing` (production batch).
**Dimensions:** `dim_warehouse`, `dim_carrier`, `dim_plant`, conformed `dim_medicine` (SCD-2) and `dim_date`
(role-playing: snapshot, expiry, dispatch, promised, actual completion, release), junk dimensions
`dim_inventory_profile`, `dim_shipment_profile`, `dim_mfg_profile`.

Run order: switch on `dag_05_inventory_transform` and trigger it once (baseline, publishes `mart.refresh_status` refresh 0),
then trigger `dag_06_phase2_refresh` twice. Each refresh adds 50 manufacturing batches, 150 shipment lines and
~45 days of snapshots for the new lots plus 300 existing lots that keep ageing.

Risk thresholds (`src/transform/inv_mart.py`): stockout risk if days of cover < 7 or >= 10% of lot snapshots depleted;
overstock if utilisation > 85% or days of cover > 60.

| Dashboard (Grafana) | Source |
|---|---|
| Stockout vs Overstock Monitoring (+ replenishment supply) | `mart.inv_by_warehouse`, `mart.mfg_month` |
| Near-Expiry Risk Matrix | `mart.near_expiry` |
| FEFO Compliance Score | `mart.fefo`, `mart.carrier_otif` |

Each IER dashboard starts with the same refresh row as Phase 1, read from `mart.refresh_status`.


## Phase 4 — Enterprise Fact Constellation (bonus)

The three marts share conformed dimensions (`dim_medicine`, `dim_date`, `dim_warehouse`, `dim_carrier`), so their
eight facts form one **fact constellation**: demand (`fact_pharmacy_sale`, `fact_hospital_demand`), supply and stock
(`fact_manufacturing`, `fact_shipment`, `fact_inventory_snapshot`) and cold-chain risk (`fact_sensor_reading`,
`fact_thermal_exposure_hourly`, `fact_shipment_traceability`).

```
 realtime_sim (6 threads) ──► landing/  ──► dag_02 (files, */5)  ──┐
   manufacturing · shipments      stream_feed/ ──► dag_10 (stream, */2) ─┤──► stg.*
   warehouse · sales · iot · scenarios                                 │
                                                                        ▼
 dag_11_enterprise_master (*/10)   sensors ─► [sdi_mart] [ier_mart] ─► sense_p2_conformed ─► [trace_mart]
                                    ─► sense_*_ready ─► [enterprise] repair → build → validate → publish → benchmark
                                    ─► record_run_sla                          │
                                                                               ▼
                       mart.ent_*  ──►  360° Inventory Intelligence      ops.*  ──►  Data Engineering Observability
```

### Master workflow — `dag_11_enterprise_master` (every 10 minutes)

* **Consolidation:** the per-mart builds (formerly `dag_03`/`dag_05`/`dag_08`) are task groups of one DAG.
  Every DuckDB writer runs in the single-slot pool `duckdb_writer`, shared with `dag_10`, so the stream and the
  master never fight over the DuckDB lock.
* **Change detection:** each mart group starts with a short-circuit that runs the group only if its staging sources
  received rows after the mart's last publish (`ops.batch_ingestion_log` vs the mart's refresh status).
* **Cross-DAG sensors:** `wait_batch_ingestion_idle` (dag_02 idle, no settled file in `landing/`) and
  `wait_stream_idle` (dag_10 idle).
* **Cross-mart dependency sensors:** `sense_p2_conformed` holds the traceability build until P2 has published
  `fact_shipment` (P3 joins it); `sense_sdi_ready`, `sense_ier_ready`, `sense_trace_ready` hold the enterprise build
  until every mart has published the data that was staged when the run started (watermarks in `capture_watermark`).
* **Retries and SLA:** 3 retries with exponential back-off (20 s → 5 min), 15-minute task timeout, 45-minute run
  timeout, Airflow SLA of 18 minutes from the logical date, i.e. 8 minutes after the run starts, because a scheduled
  run starts when its 10-minute interval closes (`ops.sla_miss_log`), a 120-second per-task duration
  budget and a 480-second run SLA. Every attempt, retry, failure and breach is logged by callbacks to
  `ops.pipeline_task_log`; `record_run_sla` writes one row per run to `ops.pipeline_run_log`.

### Multi-fact query optimisation (drill-across)

`src/transform/enterprise.py` aggregates each fact to the conformed grain (medicine × warehouse × day) in its own
`ent_f_*` table and joins only those aggregates. Joining the raw facts would fan out (sale × every snapshot of its lot
× every reading of its shipment). `validate_constellation` reconciles sales, released packs and stock back to the
facts and checks that the raw and optimised variants return the same totals. Benchmarked in `ops.query_log`:

| Query | Base (raw facts) | Optimised (aggregates) |
|---|---|---|
| E1 supply / demand / stock by medicine × month | ~230 ms | ~45 ms |
| E2 warehouse × medicine position (cover, in-transit, risk) | ~105 ms | ~3 ms |
| E3 warehouse stock vs cold-chain, daily | ~110 ms | ~17 ms |
| E4 packs sold from lots received on excursion shipments | ~60 ms | ~3 ms |

Early-arriving facts: telemetry can be loaded by the 2-minute stream before the shipment's delivery line reaches
`fact_shipment`; `repair_late_links` links those readings to the medicine and carrier once the shipment is known.

### 24/7 real-time simulation — `src/generator/realtime_sim.py`

One process, one shared simulated world, one thread per source: **manufacturing** releases (favouring medicines with
low network cover), **shipments** carrying released batches to the DC with the least stock, **warehouse** end-of-day lot
snapshots (receipts become quarantined lots, picks follow sales FEFO), **sales** (pharmacy transactions picked from
real lots, lost when a medicine has no stock; hospital demand at each month rollover), **iot** (transit telemetry for
every shipment on the road + hourly cold-room loggers, 0.2% deliberately malformed), **scenarios** (demand surges,
cold-room failures, refrigerated-carrier degradation). A supervisor thread restarts a crashed stream and writes
heartbeats to `ops.sim_heartbeat`.

```bash
docker compose --profile sim up -d simulator        # start (one simulated day every 5 minutes)
docker compose logs -f simulator                    # watch
docker compose stop simulator                       # stop (buffers are flushed)
SIM_DAY_SECONDS=60 docker compose --profile sim up -d simulator   # faster clock
```

The clock starts the day after the last staged warehouse snapshot. Files are named `*_rt_*.csv`. Switch on
`dag_02_ingestion`, `dag_10_iot_microbatch` and `dag_11_enterprise_master`. Do not run the Phase 1–3 refresh
DAGs (06/07/09) while the simulator runs: both continue the same id sequences.

### Dashboards

| Dashboard | Question | Source |
|---|---|---|
| Carrier OTIF & Freight Cost Efficiency | Which carriers deliver OTIF, what does a successful delivery cost, where should volume move? | `mart.p3_carrier_month` |
| Cold-Chain Excursion Heatmaps | Where and when do temperatures leave the safe range, and which batches must be quarantined? | `mart.p3_zone_hour`, `p3_zone_month`, `p3_vehicle_month`, `p3_excursions` |
| 360° Inventory Intelligence | Where will we run short, lose stock to expiry or ship compromised product, and what first? | `mart.ent_net_day`, `ent_wh_day`, `ent_position` |
| Data Engineering Observability | Is every component healthy right now (generator, ingestion, marts, constellation, DAGs)? | `ops.*`, Airflow metadata DB (datasource `Airflow-Meta`) |

All four share one layout (header, 4 KPI tiles with context line and trend, 2 × 2 charts, drill-down tables,
definitions), one palette and cross-links (top bar, and clickable carrier / medicine / warehouse / DAG cells).
They are generated by `scripts/build_dashboards.py`. The BI boards' default time windows are fitted to the data
when the script runs; re-run it after the simulator has moved the clock forward a few weeks:

```bash
python scripts/build_dashboards.py     # Grafana reloads the files within ~10 s
```

### Reset to before Phase 4

```bash
docker compose stop simulator
docker compose exec -T postgres pg_restore -U airflow -d staging --clean --if-exists < data/backups/staging_pre_phase4.dump
cp data/backups/sdi_pre_phase4.duckdb data/warehouse/sdi.duckdb
rm -f data/landing/*_rt_* data/stream_feed/*_rt_*
```
