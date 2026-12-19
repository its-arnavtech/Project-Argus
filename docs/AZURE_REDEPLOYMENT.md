# Azure redeployment and résumé evidence

The July 2026 deployment was torn down. The repository records the previous
Azure runs and provides a Terraform configuration for a fresh subscription.
The commands below use PowerShell and assume you start in the repository root.

## What the project supports

| Résumé claim | Repository evidence |
|---|---|
| Scored accounts for AML risk with Rust, Event Hubs, Cosmos DB and GraphSAGE | Rust enriches and publishes transactions. Python consumes batches, updates a graph warm-started from parquet and writes account scores to Cosmos Gremlin. LangGraph discovers flagged accounts and drafts SAR-style narratives. The labeled fraud rings used to evaluate the model are synthetic. [Architecture](architecture/architecture_diagram.md) · [Example draft](architecture/example_sar_draft.md) |
| Streamed 590K real transactions at 15.1K events/s | The 15,150.7 events/sec run sent 590,860 replay events on Standard Event Hubs with 12 throughput units. The replay comprises 590,540 IEEE-CIS transactions and 320 injected transfers. [Dataset recap](architecture/chunk1_data_eda_summary.md) · [Benchmark log](../context.md) |
| Bulk-loaded 40,289 accounts and 1.93M edges | The historical Gremlin run loaded 142,395 vertices, including 40,289 accounts, and 1,930,094 of 1,930,979 planned edges. The remaining 885 failed around token expiry. The current loader refreshes based on the token's expiry. [Engineering record](ENGINEERING_JOURNEY.md) · [Loader](../graph/loader.py) |
| Fixed a 6 GB memory failure and provisioned Azure with Terraform | The original per-event AMQP send attempt reached 6.3+ GB before it was killed. Batch sends recovered throughput, and subsequent work capped concurrent batch dispatch. The current replay also bounds the number of pending events. Terraform was used for the historical environment and its benchmark changes. [Benchmark log](../context.md) · [Terraform history and resources](architecture/final_resource_inventory.md) |

## Terraform's role

The first apply creates the resource group, Event Hubs namespace and hub,
Cosmos Gremlin account/database/graph, Key Vault, Azure role assignments,
budget alert, private ACR and Container Apps environment. Terraform outputs
the resource names and endpoints the local programs read. The dev defaults
are 1 Event Hubs throughput unit, 2 partitions and 1,000 Cosmos RU/s. A fresh
subscription needs an available Cosmos free-tier slot to use that default.
Set `cosmos_free_tier_enabled = false` on the first apply if the slot is
already occupied and paid Cosmos throughput is intended.

`enable_foundry = true` adds the Foundry account, project, GPT-5-mini deployment
and inference role. Check the pinned model version, GlobalStandard capacity
and regional quota for the target subscription. The Terraform deployer needs
access to create resources and role assignments. Gremlin uses the recorded
data-plane Entra token path and a Gremlin role assignment at graph scope.
Verify those operations on the new account after Azure role propagation.
[Gremlin role assignments](https://learn.microsoft.com/en-us/azure/templates/microsoft.documentdb/2025-05-01-preview/databaseaccounts/gremlinroleassignments) ·
[Foundry model lifecycle](https://learn.microsoft.com/azure/ai-foundry/concepts/model-lifecycle-retirement) ·
[Azure OpenAI Chat Completions auth](https://learn.microsoft.com/en-us/rest/api/aifoundry/azureopenai/chat)

### Provision and connect a new subscription

1. Sign in with Azure CLI and select the target subscription. Copy
   `infra/envs/dev/terraform.tfvars.example` to `infra/envs/dev/terraform.tfvars`.
   Use the new subscription ID, budget email and first day of the current UTC
   month for `budget_start_date`. Keep that date for subsequent applies. Use
   fresh Terraform state for the new subscription and keep state files private.
2. Review the plan before applying. The budget resource sends alerts at its
   thresholds. Azure services continue to accrue charges while provisioned.

   ```powershell
   terraform -chdir=infra/envs/dev init -lockfile=readonly
   terraform -chdir=infra/envs/dev plan
   terraform -chdir=infra/envs/dev apply
   ```

3. Export the generated environment values into each local shell that runs
   Argus. As the deployer, create `argus-pii-salt` in the new Key Vault with a
   strong random value. Store the value directly in the vault so it stays out
   of Terraform state. The caller uses its Azure CLI identity for the smoke
   test, and Rust fetches the salt from the vault when `ARGUS_PII_SALT` is unset.

   ```powershell
   $argusEnv = terraform -chdir=infra/envs/dev output -json runtime_environment | ConvertFrom-Json
   $argusEnv.PSObject.Properties | ForEach-Object { Set-Item "Env:$($_.Name)" $_.Value }
   Remove-Item Env:ARGUS_PII_SALT -ErrorAction SilentlyContinue
   ```

4. Optional container deployment. Build and push an image using an identity
   with write access to ACR, set the same `ingestion_image_tag` in `terraform.tfvars`,
   and review the second plan. The registry-pull identity gets `AcrPull` on the
   first apply, before Container Apps checks the private image. The app's
   system identity authenticates to Event Hubs and Key Vault. Verify that ACR
   accepts ARM audience tokens if a subscription policy changes the registry
   defaults. [Managed identity for private image pulls](https://learn.microsoft.com/en-us/azure/container-apps/managed-identity-image-pull)

   ```powershell
   $registry = terraform -chdir=infra/envs/dev output -raw container_registry_name
   $server = terraform -chdir=infra/envs/dev output -raw container_registry_login_server
   az acr config authentication-as-arm show --registry $registry
   az acr login --name $registry
   docker build -t "${server}/argus-ingestion:argus-v1" ingestion
   docker push "${server}/argus-ingestion:argus-v1"
   ```

   The optional app reproduces the historical hosting configuration and idles
   without a replay file. Run the workload from the local shell for the smoke
   test. The app's historical KEDA rule watches Event Hubs backlog on the
   producer side. A persistent consumer would require a separate deployment
   and checkpointing.

### Run the Azure smoke test

Use Python 3.13 for the full dependency set and Rust 1.96 or newer. If the
parquet and JSONL inputs are missing, prepare them with the three data scripts.
IEEE-CIS acquisition requires Kaggle access and acceptance of the competition
rules. Use the committed model with the matching historical corpus. Train a
new model for evaluation on a different corpus, including the synthetic fallback.

```powershell
python -m pip install -r data/requirements.txt -r graph/requirements.txt -r ml/requirements.txt -r agents/requirements.txt
python data/scripts/acquire_ieee_cis.py
python data/scripts/ring_injector.py
python data/scripts/export_ingestion_jsonl.py
```

1. Populate a new, empty graph with `python graph/loader.py`. This command
   drops existing graph data before loading the representative subset. Run
   `python graph/loader.py --validate` to check the traversals independently.
2. Confirm Key Vault and Event Hubs send/receive access with a small replay.
   Capture and compare partition sequence deltas on a quiet hub. Use a
   temporary dead-letter file or check its size before and after the replay.

   ```powershell
   $env:ARGUS_EVENT_LIMIT = '100'
   python tests/load/eventhub_marker.py capture | Set-Content -Encoding ascii "$env:TEMP/argus-marker.json"
   cargo run --manifest-path ingestion/Cargo.toml --locked --release --example eventhub_validate
   python tests/load/eventhub_marker.py count "$env:TEMP/argus-marker.json"
   ```

3. Start the Python consumer with `python -u ml/inference/inference_service.py`.
   Wait for the receiver-ready message and replay `data/simulated/validation_events.jsonl`
   using Rust in a second shell with the Terraform environment from step 3
   above. The ring-focused input exercises accounts loaded by the subset loader.
   Confirm that `python ml/inference/inference_service.py --validate` finds scores.

   ```powershell
   $env:ARGUS_SINK = 'eventhub'
   $env:ARGUS_INPUT_JSONL = 'data/simulated/validation_events.jsonl'
   Remove-Item Env:ARGUS_EVENT_LIMIT -ErrorAction SilentlyContinue
   cargo run --manifest-path ingestion/Cargo.toml --locked --release
   ```

   Generate the ring-focused file with `python ml/inference/prepare_validation_events.py`
   if missing. For a deterministic demo on the loaded subset, run
   `python ml/inference/batch_score_accounts.py --ring-members` to write
   GraphSAGE scores directly from the local snapshot.
4. With Foundry enabled, run `python agents/orchestrator.py --limit 3` and
   check the groundedness status and the stored draft. Run
   `python dashboards/export_tableau_extract.py` to refresh the Tableau data.

Reserve `graph/loader.py --full` for a new or disposable graph. The historical
bulk-load test raised Cosmos to 10,000 RU/s with `benchmark_cosmos_throughput`
and used a separate Premium namespace via `enterprise_benchmark_enabled` for
its Event Hubs run. The 15.1K events/sec figure came from a separate Standard
run with `load_test_eventhub_capacity = 12`. Review the costs and replacement
actions if switching tiers or removing a benchmark namespace.

## Validation without a subscription

```powershell
terraform -chdir=infra/envs/dev init -backend=false -lockfile=readonly
terraform -chdir=infra/envs/dev fmt -check -recursive
terraform -chdir=infra/envs/dev validate
terraform -chdir=infra/envs/dev test
cargo test --manifest-path ingestion/Cargo.toml --locked --release
python -m pytest tests/unit -q
python ml/training/eval_full_scale.py
```

The December 2026 audit passed Terraform validation, both mocked plans,
11 Rust tests and 31 Python tests. A local file-sink replay acknowledged all
590,860 records with zero dead letters and a 73.4 MiB peak working set. The
Linux ingestion image also built and processed three smoke-test records.

GraphSAGE reproduced the held-out synthetic-ring results across the same
40,289-node snapshot (42 true positives, 9 false negatives, zero false
positives). With mocked cloud calls, the streaming consumer wrote scores, the
LangGraph pipeline regenerated an empty draft, and the Tableau exporter
wrote the full extract from an empty score set. A live subscription is still
needed to verify Azure policy, quotas, identity propagation, Gremlin writes
and the historical Event Hubs rates against the updated code.
