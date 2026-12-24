# Google Cluster Data 2011 - PySpark Analysis

This project explores the Google Cluster Data 2011 trace using Apache Spark (PySpark) in local mode (`local[*]`). The goal was to understand how a large-scale production cluster behaves in practice: how machines are configured and maintained, how jobs and tasks are scheduled or evicted, whether resource requests match real usage, and how Spark itself scales when processing these tables.

This repository has two parts: the Google 2011 analysis (below) and the [Azure 2017 analysis](#azure-vm-analysis-with-pyspark), which compares Azure with Google.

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

---

## Azure VM analysis with PySpark

In this part we study how virtual machines (VMs) are used in the Azure cloud. We use PySpark and a public Azure dataset from 2017. We also compare Azure with the Google 2011 cluster, and we test how fast Spark runs.

This is the "other datasets" extension of the Spark lab (section 5.4.4).

### Main results

- **A few long-lived VMs use most of the capacity:** Only 7.6% of VMs live 7 days or more, but they take 88% of the reserved core-hours.
- **Most reserved CPU is not used:** VMs use only 8.3% of the CPU reserved for them.
- **The customer tells us more than the VM size:** The customer (subscription) explains 45% of the differences in CPU use. The VM size explains only 5%. This helps to guess the CPU use of new VMs (question 11).
- **A few customers cause most of the waste.** The top 10% cause 74% of the unused CPU, but almost all customers use little of what they reserve (question 12).
- **Google uses its reserved CPU better:** Google uses 38.5% of it, and Azure uses 8.3%.
- **Parquet and caching make Spark faster:** Parquet is 2.2x faster than CSV on 8 threads. Caching makes the CSV version 3.5x faster.

### Words used here

- **Core-hour:** one core reserved for one hour. A VM with 4 cores that runs for 2 hours reserves 8 core-hours.
- **Subscription:** an Azure customer account. One customer can have several.
- **Deployment:** a group of VMs that a customer creates together.
- **P95 of maximum CPU:** the VM's CPU peaks are below this value 95% of the time. It shows how high the peaks go, without the rare extremes.

### The data

| | Google 2011 | Azure 2017 |
|---|---|---|
| Content | Jobs and tasks on about 12,500 machines | 2,013,767 VMs from 5,958 subscriptions |
| Duration | 29 days | 30 days |
| CPU size | Compared with the largest machine | Number of virtual cores |
| CPU use | Every 5 minutes, per task | Every 5 minutes, per VM |
| Memory use | Yes | No, only the reserved memory |
| Priorities and evictions | Yes | No |
| Physical machines | Yes | No |

We use two parts of the Azure data:

- **Full trace:** all VMs, for all 30 days. This comes from the VM table, which already gives the average and P95 CPU of each VM.
- **First 29 hours:** CPU files 1 to 5 out of 125 (50 million rows). The files are sorted by time, so this is the start of the trace and not a random sample.

The two parts give different results. The average CPU per VM is 11.0% in the first 29 hours, but 15.1% in the full trace. The first 29 hours miss most of the short-lived VMs. This is why we use the full trace when we can.

The 12 questions of the lab are about the Google dataset, and they are answered in the Google project. Here we check which ones can also be asked for Azure:

| Lab question | Same idea for Azure | Section |
|---|---|---|
| Q1: machine sizes | VM sizes | 1 |
| Q4: jobs and tasks per scheduling class | VMs per category (a similar idea, not the same thing) | 1 |
| Q8: requested and used resources | Reserved and used cores | 2 and 5 |
| Q10: over-commitment | Is there room for over-commitment? | 2 |
| Q11: our original question 1 | Can we predict the CPU use of a new VM? | 3 |
| Q12: our original question 2 | Do a few customers cause most of the wasted CPU? | 4 |
| Q2, Q3: machine maintenance | Not possible: no data about physical machines | |
| Q5, Q6: killed and evicted tasks | Not possible: we know when a VM was deleted, but not why | |
| Q7: tasks of a job on the same machine | Not possible: we do not know which machine runs each VM | |
| Q9: machine load and evictions | Not possible: no machines and no evictions in the data | |

### Results

#### 1. Which VMs use the capacity? (full trace)

![Share of VMs and core-hours by size, lifetime and category](azure-spark-analysis/azure_figures/azure_summary.png)

Blue shows the share of VMs. Orange shows the share of core-hours. They are very different:

- **Size:** half of the VMs have 1 core, but they take only 22% of core-hours. VMs with 4 or 8 cores take 55%.
- **Lifetime:** half of the VMs live 40 minutes or less. VMs that live less than 1 hour are 56% of all VMs, but take only 0.4% of core-hours.
- **Category:** interactive VMs are 3% of VMs, but take 30% of core-hours. They all ran for at least 70 hours.

So the cloud provider has two different jobs: start many short VMs quickly, and find a good place for the few long-lived VMs.

#### 2. How much of the reserved CPU is used?

![CPU distribution and reserved against used cores](azure-spark-analysis/azure_figures/azure_utilization.png)

- **Left (full trace):** average CPU is low. About half of the VMs (49%) use 10% CPU or less on average. But peaks can be high: for 42% of VMs, the P95 of maximum CPU is above 80%.
- **Right (first 29 hours):** about 325,000 cores are reserved, but only 8% are used on average. Even if all VMs had their peak at the same time, they would use at most 18.3%.

The high peaks come mostly from short VMs. For VMs that live 7 days or more, the middle (median) P95 value is only 21%.

This suggests that Azure could over-commit CPU, which means promising more cores than the machines really have. Long-lived VMs look like the best choice for this. But the data does not say which VMs share a machine, so we cannot measure the risk.

#### 3. Question 11 (original): can we predict the CPU use of a new VM? (full trace)

 Most of the lab questions describe the past. This one asks if the past helps us to guess the future. It is also useful: over-commitment is safer when the provider can guess how much CPU a new VM will use. We could not reuse question 11 of the Google project (noisy neighbors), because Azure does not say which VMs share a machine.

**Step 1: which VMs look alike?** We put VMs into groups, for example by customer or by size. Then we checked how similar the average CPU is inside each group. A high score means that the VMs of a group behave in the same way. We corrected the score for the number of groups, because many small groups can give a high score by chance.

![Differences in CPU use explained by each group](azure-spark-analysis/azure_figures/azure_predictors.png)

VMs of the same deployment (51%) or the same customer (45%) are similar. VMs of the same size are not (5%).

**Step 2: a test on new VMs.** We cut the trace in the middle, at day 15:

- **Past:** 773,832 VMs that ended before day 15. We compute the average CPU of each group.
- **New:** 1,093,678 VMs created after day 15. The guess for a new VM is the past average of its group. If the group is new, we use the general average.

![Error of the guess for new VMs](azure-spark-analysis/azure_figures/azure_q11_prediction.png)

| Guess based on | Average error | Error of 10 points or less |
|---|---:|---:|
| Same guess for all VMs | 11.9 points | 45% |
| VM size | 11.8 points | 50% |
| Customer | 8.5 points | 69% |
| Customer and size | 8.2 points | 70% |

**Answer:** yes, partly. The past VMs of a customer are a useful guide, and the VM size alone almost does not help. With the customer, the average error is 29% lower than with the same guess for all. This works for most new VMs, because 97% of them belong to a customer already seen in the past.

But the guess is not perfect: about 3 new VMs out of 10 still have an error above 10 points. Also, customers with many VMs count more in this test. If every customer counts the same, the gain is smaller (from 14.5 to 11.8 points).

Microsoft uses a similar idea in its Resource Central system, which learns from the past VMs of each customer.

#### 4. Question 12 (original): do a few customers cause most of the wasted CPU? (full trace)

The lab questions look at machines, jobs and tasks, but not at the people behind them. If a few customers cause most of the waste, the provider can contact them first. This is also question 12 of the Google project, so we can compare the two platforms.

Here, "wasted" means reserved but not used.

![Cumulative share of VMs and core-hours by subscription](azure-spark-analysis/azure_figures/azure_subscription_pareto.png)

A small group of customers uses most of the platform. The top 10% created 94% of the VMs and reserved 74% of the core-hours. The first number is higher because some customers create many short VMs, and these take few core-hours.

![Unused CPU by customer group](azure-spark-analysis/azure_figures/azure_q12_waste.png)


**Answer:** yes. The 10% of customers with the most waste cause 74% of it. In the Google trace, the top 10% of users cause 91%.

But big customers are not less careful than the others. They waste more because they reserve more. In fact, they use a larger part of their CPU than small customers. Low use is found almost everywhere: 65% of customers use less than 5% of the CPU they reserve.

So the provider can do two things: help the few biggest customers to choose smaller VMs, and use over-commitment for everyone. We do not know why the CPU is not used. Some customers may keep free CPU on purpose, to be ready for peaks.

#### 5. Google and Azure

![Google and Azure compared](azure-spark-analysis/azure_figures/google_azure_comparison.png)

| Measure | Google 2011 | Azure 2017 |
|---|---:|---:|
| Used part of the reserved CPU | 38.5% | 8.3% |
| Correlation between reserved and used CPU | 0.22 | 0.37 |
| Tasks or VMs of the top 10% | 91% | 94% |
| Reserved CPU-hours of the top 10% | 90% | 74% |
| Used CPU-hours of the top 10% | 97% | 86% |

- **CPU use:** Google uses more of its reserved CPU. One possible reason is that Google runs its own jobs, while Azure customers choose a fixed VM size and may leave the VM running. Our data cannot prove this.
- **Reserved and used CPU:** the correlation is weak on both platforms. Asking for more CPU does not always mean using more CPU.
- **Customers:** on both platforms, a small group uses most of the resources.

The two datasets do not measure CPU in the same unit. For this reason, we compare only percentages and correlations. The Google numbers come from files 90 to 99. The Azure numbers come from the full trace.

#### 6. How fast is Spark?

The test reads 50 million rows, computes the CPU use of each VM, joins the result with the VM table, and runs four actions. We used a laptop with 4 physical cores (8 threads) and 32 GB of RAM.

![Spark benchmark](azure-spark-analysis/azure_figures/spark_benchmark.png)



- **File format:** Parquet is always faster than CSV. Spark reads only the columns it needs and does not have to parse text. Converting the files took about 100 seconds, and it is done only once.
- **Threads:** with 8 threads instead of 1, CSV is 2.3x faster and Parquet is 1.9x faster. The gain is far from 8x. One reason is that Spark cannot split a gzip file. The 5 CSV files give at most 5 reading tasks, and the VM table is one file read by one task.
- **Caching:** without cache, Spark does all the work again for each of the four actions. With cache, CSV is 3.5x faster and Parquet is 2.7x faster.
- **Shuffle partitions:** 8 partitions are about 17% faster than 200. The difference is small, partly because Spark joins small partitions together automatically.

### Limits of this work

- The detailed CPU data covers only the first 29 hours, so we cannot see weekly patterns.
- About 9% of VMs were already running at the start of the trace, or still running at the end. Their real lifetime is longer than what we measure.
- 53,467 VMs have a lifetime of zero, because they were created and deleted in the same 5 minutes. We count them as VMs, but they add no core-hours.
- There is no data about memory use.
- The category is unknown for 58% of VMs, but these take only 8% of core-hours. The data spells it `Unkown`.
- The two datasets are 6 years apart and describe different services. So the differences do not come only from the company.

### How to run

You need Java 21 and Python 3.12. Run all the commands of this part from the Azure folder:

```bash
cd azure-spark-analysis
```

**1. Install the packages**

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

**2. Download the data**

The files are listed in the [Azure V1 documentation](https://github.com/Azure/AzurePublicDataset/blob/master/AzurePublicDatasetV1.md).

- Put `vmtable.csv.gz` in `azure_data/vm_metadata/`.
- Put CPU files 1 to 5 in `azure_data/vm_cpu/`.

**3. Run the scripts from the project folder**

```bash
python azure/population_analysis.py   # full trace, about 1 minute
python azure/q11_q12.py               # questions 11 and 12, about 1 minute
python azure/analysis.py              # first 29 hours, about 3 minutes
python azure/to_parquet.py            # makes a Parquet copy (4.4 GB)
rm -f azure_results/benchmark.csv     # removes old times before a new test
azure/run_benchmarks.sh 2 4           # 2 CSV runs and 4 Parquet runs, about 35 minutes
python azure/make_plots.py            # draws the figures
python azure/compare_google.py        # compares Google and Azure
```

### Project files

Click on a file name to open it.

**Code**

| File | What it does |
|---|---|
| [load_data.py](azure-spark-analysis/azure/load_data.py) | Starts Spark and reads the Azure files. The other Spark scripts use it. |
| [population_analysis.py](azure-spark-analysis/azure/population_analysis.py) | Studies all VMs for the full 30 days (sections 1 to 4). |
| [q11_q12.py](azure-spark-analysis/azure/q11_q12.py) | Answers questions 11 and 12: the test on new VMs and the wasted CPU (sections 3 and 4). |
| [analysis.py](azure-spark-analysis/azure/analysis.py) | Studies the CPU use in the first 29 hours (section 2). |
| [compare_google.py](azure-spark-analysis/azure/compare_google.py) | Compares Google and Azure and draws the figure (section 5). |
| [to_parquet.py](azure-spark-analysis/azure/to_parquet.py) | Makes a Parquet copy of the CPU files for the speed test. |
| [benchmark.py](azure-spark-analysis/azure/benchmark.py) | Measures the time of one Spark setup (section 6). |
| [run_benchmarks.sh](azure-spark-analysis/azure/run_benchmarks.sh) | Runs all the speed tests, one after the other. The two numbers are the CSV runs and the Parquet runs. |
| [make_plots.py](azure-spark-analysis/azure/make_plots.py) | Draws all the other figures from the result tables. |
| [plot_style.py](azure-spark-analysis/azure/plot_style.py) | Colors and style shared by all figures. |
| [requirements.txt](azure-spark-analysis/requirements.txt) | List of Python packages to install. |

**Results: full trace**

| File | What it contains |
|---|---|
| [population_summary.csv](azure-spark-analysis/azure_results/population_summary.csv) | Main numbers: VMs, customers, core-hours and CPU use. |
| [population_by_cores.csv](azure-spark-analysis/azure_results/population_by_cores.csv) | VMs and core-hours for each VM size. |
| [population_by_lifetime.csv](azure-spark-analysis/azure_results/population_by_lifetime.csv) | VMs and core-hours for each lifetime group. |
| [population_by_category.csv](azure-spark-analysis/azure_results/population_by_category.csv) | VMs and core-hours for each category. |
| [population_cpu_cdf.csv](azure-spark-analysis/azure_results/population_cpu_cdf.csv) | Percentage of VMs at or below each CPU level. |
| [population_predictors.csv](azure-spark-analysis/azure_results/population_predictors.csv) | How well each group explains the CPU use of its VMs. |
| [population_subscriptions.csv](azure-spark-analysis/azure_results/population_subscriptions.csv) | VMs and core-hours for each customer. |
| [q11_prediction_test.csv](azure-spark-analysis/azure_results/q11_prediction_test.csv) | Error of each type of guess for new VMs (Q11). |
| [q12_waste_by_customer_group.csv](azure-spark-analysis/azure_results/q12_waste_by_customer_group.csv) | Reserved and wasted CPU for big and small customers (Q12). |
| [q12_waste_summary.csv](azure-spark-analysis/azure_results/q12_waste_summary.csv) | Waste of the top 10%, and customers who use less than 5% (Q12). |
| [vm_core_distribution.csv](azure-spark-analysis/azure_results/vm_core_distribution.csv) | Number of VMs and average memory for each VM size. |
| [vm_category_distribution.csv](azure-spark-analysis/azure_results/vm_category_distribution.csv) | Number of VMs and average cores for each category. |

**Results: first 29 hours**

| File | What it contains |
|---|---|
| [azure_summary.csv](azure-spark-analysis/azure_results/azure_summary.csv) | Main numbers for the VMs seen in the first 29 hours. |
| [window_timeline.csv](azure-spark-analysis/azure_results/window_timeline.csv) | Reserved and used cores every 5 minutes. |
| [vm_load_distribution.csv](azure-spark-analysis/azure_results/vm_load_distribution.csv) | Number of VMs for each level of CPU use. |
| [subscription_concentration.csv](azure-spark-analysis/azure_results/subscription_concentration.csv) | Number of VMs and CPU use for each customer. |
| [subscription_pareto.csv](azure-spark-analysis/azure_results/subscription_pareto.csv) | Share of VMs that belong to the top 10% of customers. |

**Results: comparison and speed tests**

| File | What it contains |
|---|---|
| [google_azure_comparison.csv](azure-spark-analysis/azure_results/google_azure_comparison.csv) | The numbers used to compare Google and Azure. |
| [benchmark.csv](azure-spark-analysis/azure_results/benchmark.csv) | Time of every speed test. |
| [benchmark_summary.csv](azure-spark-analysis/azure_results/benchmark_summary.csv) | Median, shortest and longest time for each setup. |

**Results from the Google project**

| File | What it contains |
|---|---|
| [q8_summary.csv](azure-spark-analysis/google_results/q8_summary.csv) | Requested and used resources (Q8). |
| [q12_users.csv](azure-spark-analysis/google_results/q12_users.csv) | Jobs, tasks and CPU use for each user (Q12). |
| [q12_summary.csv](azure-spark-analysis/google_results/q12_summary.csv) | Share of jobs, tasks and wasted CPU of the top 10% of users (Q12). |

**Figures**

| File | What it shows |
|---|---|
| [azure_summary.png](azure-spark-analysis/azure_figures/azure_summary.png) | Which VMs use the capacity (section 1). |
| [azure_utilization.png](azure-spark-analysis/azure_figures/azure_utilization.png) | How much reserved CPU is used (section 2). |
| [azure_predictors.png](azure-spark-analysis/azure_figures/azure_predictors.png) | Which VMs look alike (section 3). |
| [azure_q11_prediction.png](azure-spark-analysis/azure_figures/azure_q11_prediction.png) | Error of the guess for new VMs (section 3). |
| [azure_subscription_pareto.png](azure-spark-analysis/azure_figures/azure_subscription_pareto.png) | How much the biggest customers use (section 4). |
| [azure_q12_waste.png](azure-spark-analysis/azure_figures/azure_q12_waste.png) | Unused CPU for big and small customers (section 4). |
| [google_azure_comparison.png](azure-spark-analysis/azure_figures/google_azure_comparison.png) | Google and Azure side by side (section 5). |
| [spark_benchmark.png](azure-spark-analysis/azure_figures/spark_benchmark.png) | Results of the speed tests (section 6). |
