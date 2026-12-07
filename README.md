# ft-llm-recovery

Stream-preserving recovery of LLM inference after a worker failure on Kubernetes. A patch to the
[llm-d](https://github.com/llm-d/llm-d-router) coordinator detects that the worker serving a streaming request has
failed, and continues the same client stream on a standby worker. The standby either recomputes the prompt prefix or
restores a protected KV-cache checkpoint. The client sees no duplicated, missing or changed tokens. The repository
contains the patch, harnesses that inject Pod deletions and process crashes on AWS, Google Kubernetes Engine (GKE) and
Modal, and an analysis script that reports exactness and recovery time for every run.

## Architecture

- **Coordinator** (`coordinator/`): llm-d-router at a pinned commit plus `llm-d-router-recovery.patch`. It fences the
  failed attempt, re-dispatches the request to a standby worker and splices the output into the open client stream.
- **Workers**: vLLM (GKE and Modal comparisons) or a reference Qwen3-0.6B worker that can save and load KV checkpoints
  (`experiments/aws_k8s/guest/image/service.py`).
- **Harnesses** (`experiments/`): create the cloud resources, deploy workers and coordinator, inject the fault, record
  every streamed chunk, then delete everything and check that nothing is left.
- **Analysis** (`experiments/analysis/summarize.py`): reads the raw per-trial files and writes one summary per run.

## Prerequisites

| Tool | Version | Needed for |
|---|---|---|
| Linux or macOS shell (Windows: WSL 2 with Ubuntu) | | everything |
| Python | 3.10 or newer (set `PYTHON=/path/to/python3` if `python3` is older) | everything |
| git | any recent | everything |
| Go | 1.21 or newer (downloads the pinned 1.27.4 toolchain itself) | `build`, `test` |
| AWS CLI | v2 | `aws` |
| Google Cloud SDK with `kubectl` and `gke-gcloud-auth-plugin` | recent | `gke`, `gke-kv` |
| Modal client | 1.6.4 (installed by `setup`) | `modal`, `modal-dynamo` |

Cloud accounts are only needed for the cloud commands.

- **AWS:** an account with CloudFormation, EC2 (run, describe and terminate instances, security groups, console
  output), S3 (create and delete a bucket and its objects) and STS `GetCallerIdentity`. You also need a subnet with
  outbound internet access and an Amazon Linux 2023 x86_64 AMI in your region.
- **Google Cloud:** a project with the Kubernetes Engine, Compute Engine and Cloud Storage APIs enabled, permission to
  create clusters, VMs and buckets, and GPU quota of at least 1 (`GPUS_ALL_REGIONS`) in the region you use.
- **Modal:** an account with GPU access.

## Setup

```bash
git clone https://github.com/pradnyesh-86/ft-llm-recovery.git
cd ft-llm-recovery
cp .env.example .env        # then fill in the values for the clouds you will use
```

- **AWS credentials:** `aws configure --profile <name>` (or `aws sso login`), then set `AWS_PROFILE` in `.env`.
- **Google Cloud:** `gcloud auth login` and set `GCP_PROJECT` in `.env`.
- **Modal:** after `./run.sh setup`, run `.venv/bin/modal setup` (or put `MODAL_TOKEN_ID` and `MODAL_TOKEN_SECRET` in `.env`).

## Run

Linux and macOS:

```bash
./run.sh all
```

Windows (PowerShell; runs the same script inside WSL):

```powershell
.\run.ps1 all
```

`all` runs `setup`, `build`, `test` and `analyse`, and creates no cloud resources. Run the experiments one at a time
with the commands below; each asks for confirmation (set `ASSUME_YES=1` to skip).

| Command | What it does |
|---|---|
| `setup` | Creates `.venv` and installs `requirements.txt` |
| `build` | Clones llm-d-router at the pinned commit, applies the patch, builds the stock and the patched coordinator for linux/amd64 and checks both SHA-256 values |
| `test` | Offline Python tests of the harnesses and the Go tests of the patched coordinator |
| `analyse` | Summarises every run under `results/` |
| `aws` | One k3s cluster on one EC2 instance: healthy, recompute, KV-restore, stock llm-d and client-retry arms under Pod deletion |
| `gke` | One GKE cluster with one GPU node: this coordinator vs NVIDIA Dynamo 1.7.0 vs stock llm-d + client retry vs client retry, under Pod deletion and process crash |
| `gke-kv` | One GKE cluster with one GPU node: KV restore vs recompute, warm and cold standby |
| `modal` | One Modal A10 container: KV restore vs recompute after a process crash |
| `modal-dynamo` | One Modal A10 container: this coordinator vs Dynamo after a process crash |
| `teardown` | Deletes leftover GKE or AWS resources of any run under `results/` |

Useful settings (in `.env` or on the command line): `AWS_RUNS`, `PROMPT_SPEC=prompts/long512.json`, `N` (trials per
condition on GKE), `FAULTS=delete,kill`, `DEST=warm,cold` (GKE KV), `MODAL_N`.

## Project structure

```
coordinator/                 llm-d-router patch and reproducible build script
experiments/aws_k8s/         AWS: bundle builder, EC2/CloudFormation controller, metrics
experiments/aws_k8s/guest/   code that runs on the cluster: worker, client, baselines, prompt token files
experiments/gke_compare/     GKE: cluster and GPU acquisition, teardown, hard-stop watchdog, comparison driver
experiments/gke_kv/          GKE: KV restore vs recompute driver
experiments/modal_gpu/       Modal: KV restore vs recompute
experiments/modal_dynamo/    Modal: comparison with Dynamo
experiments/analysis/        run summaries
experiments/fetch_model.py   downloads the pinned Qwen3-0.6B weights (Modal runs)
run.sh, run.ps1              entry points
```

## Outputs

| Path | Contents |
|---|---|
| `build/coordinators/` | `coordinator-linux-amd64.recovery` and `coordinator-upstream-linux-amd64.647ca7c` |
| `~/.cache/ft-llm-recovery/src/` | The llm-d-router source used by `build` and `test` (outside the repository; set `LLMD_SRC_DIR` to move it) |
| `results/<UTC time>-<kind>/` | One directory per run: `manifest.json` (commit, binary SHA-256, parameters), `raw/` (per-trial JSON with every chunk timestamp, logs, rendered manifests), `evidence/` (AWS metrics and cloud inventories) |
| `results/summary/summary.md`, `summary.json` | Per run and condition: trials, exact trials, recovery time median and range, time-to-first-token overhead |
| `models/Qwen3-0.6B/` | Model weights for the Modal runs (1.5 GB) |

A trial counts as exact when the streamed tokens equal the uninterrupted reference, with exactly one finish reason and
one `[DONE]`. `analyse` exits with status 1 if any trial is not exact.

## Cost and cleanup

> **Warning:** `aws`, `gke`, `gke-kv`, `modal` and `modal-dynamo` create billable cloud resources: an EC2 instance and
> an S3 bucket; a GKE cluster, a GPU node and a Cloud Storage bucket; Modal GPU containers.

Every command deletes what it created when it ends, and writes a final cloud inventory into its run directory. Each
AWS run has a 60-minute window with a hard stop. On GKE, a separate watchdog deletes the cluster `GKE_HARD_MIN` minutes
after the GPU node is ready. If a run is interrupted, run:

```bash
./run.sh teardown
```

Then check your cloud consoles for resources labelled `ft-run` (GKE) or tagged `FtRun` (AWS).

## License

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
