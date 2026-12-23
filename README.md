# Google Cluster Data 2011 - PySpark Analysis

This project explores the Google Cluster Data 2011 trace using Apache Spark (PySpark) in local mode (`local[*]`). The goal was to understand how a large-scale production cluster behaves in practice: how machines are configured and maintained, how jobs and tasks are scheduled or evicted, whether resource requests match real usage, and how Spark itself scales when processing these tables.

## Project Structure

- `data/` - Local copy of the downloaded Google Cluster Data CSV files.
- `src/load_data.py` - Shared Spark session setup and table loader.
- `src/q1_q3_machines.py` - Hardware configurations, power loss during maintenance, and downtime by CPU class.
- `src/q4_q6_jobs_tasks.py` - Scheduling classes, job/task lifecycle outcomes, and eviction rates.
- `src/q7_locality.py` - Task co-location and locality analysis.
- `src/q8_req_vs_usage.py` - Comparison between requested and actual CPU/memory usage.
- `src/q9_q10_machines_load.py` - Machine utilization vs evictions and resource over-commitment.
- `src/q11_noisy_neighbor.py` - Machine-level vs within-task CPI analysis (noisy neighbor check).
- `src/q12_users_pareto.py` - User concentration (Pareto) and CPU/memory waste.
- `src/ext1_spark_perf.py` - Spark benchmarks (core scaling, shuffle partitions, caching).
- `src/ext2_df_vs_rdd.py` - DataFrame API vs RDD API comparison.
- `src/make_plots.py` - Generates summary figures from exported CSVs in `results/`.
- `results/` - Aggregated CSV outputs produced by the scripts.
- `figures/` - Final PNG charts generated from `results/`.
- `requirements.txt` - Python dependencies.

## Overview of the Analysis

All heavy computations run in PySpark and export small summary CSVs to `results/`. Because the full `job_events`, `task_events`, and `task_usage` tables are large, the detailed analyses use partitions `90` to `99` (10 out of 500 shards), while `machine_events` covers the entire trace.

Some of the main findings highlighted by the generated figures:

### 1. Cluster Hardware and Maintenance
The cluster is dominated by a single hardware profile (`0.50 CPU / 0.50 RAM`, over half of the fleet), followed by `0.50 CPU / 0.25 RAM`. Smaller machines (`0.25 CPU`) experience maintenance more often and stay offline longer on average than larger nodes.

![Cluster hardware and maintenance](figures/fig01_machines_maintenance.png)

### 2. Scheduling Classes and Evictions
Most tasks belong to scheduling class 0, while jobs are spread more evenly across classes 0 to 2. Class 3 represents a tiny share of the workload, yet has a much higher task eviction rate than the other classes.

![Scheduling classes and evictions](figures/fig02_sched_class_evictions.png)

### 3. Over-Provisioning and Over-Commitment
Comparing requested resources against actual average usage shows clear over-provisioning, especially for CPU (weak correlation between request and usage) compared to memory. At the machine level, reserved CPU frequently exceeds 100% of nominal capacity, while actual consumption stays well below it.

![Requests vs actual usage](figures/fig03_req_vs_usage.png)

![Resource over-commitment](figures/fig05_overcommit.png)

### 4. Machine Load, Noisy Neighbor, and User Concentration
- **Load vs evictions:** Eviction frequency rises modestly with CPU utilization up to 100%, while memory utilization shows a flatter pattern (the `>= 1.0` CPU bin has only `n=2` intervals and is not representative).
- **Noisy neighbor:** At the machine level, average CPI increases with the number of co-located tasks. However, once we compare each task against its own average CPI (within-task view), the effect nearly disappears, suggesting a composition bias rather than strong interference.
- **User concentration:** A small fraction of users accounts for the vast majority of jobs, tasks, kills, and wasted CPU hours (top 10% of users drive around 88% to 97% of those metrics).

![Noisy neighbor check](figures/fig06_noisy_neighbor.png)

![User concentration and CPU waste](figures/fig07_user_pareto.png)

### 5. Spark Performance Benchmarks
We benchmarked the request-vs-usage pipeline across different core counts, `spark.sql.shuffle.partitions` values, and caching settings. Moving from 1 to 4 cores gave a clear speedup (`2.58x`, then plateauing at 8 cores), lowering shuffle partitions from the default `200` to `8` reduced local scheduling overhead, and enabling `.cache()` across 3 actions gave a `2.18x` speedup.

![Spark performance benchmarks](figures/fig08_spark_perf.png)

## How to Reproduce

### 1. Environment Setup
From the project root, create a virtual environment and install the dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

### 2. Download the Dataset
Create the target folders and download the schema, full `machine_events`, and partitions `90` to `99` of `job_events`, `task_events`, and `task_usage`:

```bash
mkdir -p data/machine_events data/job_events data/task_events data/task_usage

gsutil cp gs://clusterdata-2011-2/schema.csv ./data/
gsutil cp gs://clusterdata-2011-2/machine_events/part-00000-of-00001.csv.gz ./data/machine_events/
gsutil -m cp gs://clusterdata-2011-2/job_events/part-0009{0..9}-of-00500.csv.gz ./data/job_events/
gsutil -m cp gs://clusterdata-2011-2/task_events/part-0009{0..9}-of-00500.csv.gz ./data/task_events/
gsutil -m cp gs://clusterdata-2011-2/task_usage/part-0009{0..9}-of-00500.csv.gz ./data/task_usage/
```

Make sure the data path configured in `src/load_data.py` points to `./data/` (or wherever you choose to store these files).

### 3. Run the Analysis Scripts
Each script writes its aggregated CSVs directly into `results/`:

```bash
python src/q1_q3_machines.py
python src/q4_q6_jobs_tasks.py
python src/q7_locality.py
python src/q8_req_vs_usage.py
python src/q9_q10_machines_load.py
python src/q11_noisy_neighbor.py
python src/q12_users_pareto.py
python src/ext2_df_vs_rdd.py
```

### 4. Run the Performance Benchmarks
Run the benchmark suite across core counts, shuffle partition counts, and caching (removing any previous `results/ext1_perf.csv` first so rows are not duplicated):

```bash
rm -f results/ext1_perf.csv
python src/ext1_spark_perf.py local[1] 200 1
python src/ext1_spark_perf.py local[2] 200 1
python src/ext1_spark_perf.py local[4] 200 1
python src/ext1_spark_perf.py local[*] 200 1
python src/ext1_spark_perf.py local[*] 8 1
python src/ext1_spark_perf.py local[*] 32 1
python src/ext1_spark_perf.py local[*] 200 0
```

### 5. Generate the Figures
Once all CSV files are in `results/`, regenerate the PNG charts in `figures/`:

```bash
python src/make_plots.py
```

## Notes and Limitations
- Detailed job and task analyses reflect the `90-99` partition subset, not the entire 29-day cluster trace.
- Tasks that started before partition `90` may lack matching `SCHEDULE` events, so over-commitment metrics focus on 5-minute intervals where 100% of task requests are known.
- Partial edge time bins and unclosed `REMOVE` maintenance intervals are excluded where they would distort averages.
