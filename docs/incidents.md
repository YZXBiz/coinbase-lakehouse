# Incident notes

Found in live runs, not by tests:

- **Websocket feeds lose data.** The continuity check caught 34 missing trades after a socket reconnect, and 373
  during an ingester redeploy: the old Cloud Run instance stopped about 30 seconds before the new one had
  subscribed. The backfill DAG recovered them from REST, and the reconciliation check confirmed the gold bars
  then included every trade. That is why backfill now runs hourly instead of on demand.
- **The Terraform provider returns the Kafka bootstrap address without a port.** The Python producer
  (librdkafka) defaulted to 9092 and worked; Spark's Java client rejected it. A stream restart exposed
  it, and `infra/main.tf` now normalises the address.
- **A null Kafka value broke the stream** because bronze declared `payload NOT NULL`. The raw layer must accept
  anything, so it is fixed by an idempotent schema migration (`lakehouse/tables.py`, `migrate`).
- **Spark driver output reaches Cloud Logging as a string** in `jsonPayload.message`, so log-based metrics
  regex-extract fields from it.
- **Iceberg's catalog cache plus `foreachBatch`'s cloned session served stale snapshots**, so the cache is off.
- **Cold start, found by a from-zero `make up`:** the first pipeline run hit an empty bronze table, and the cloud
  runtime's Iceberg throws on an `availableNow` read of a table with no snapshot (the local Iceberg does not).
  Every job also re-ran `ALTER TABLE` at start, and four jobs starting together plus the stream's per-minute
  commits collided (`CommitFailedException`). Airflow's retry recovered it; the fixes are skip-when-empty and
  start-up DDL that commits only when something changes (tested by checking table metadata versions).
- **The ingester's `published` count measured the wrong thing**, found in review of the ingester's failure path: it
  counted trades handed to the Kafka client, which buffers while the broker is unreachable, so the
  silent-ingester alert could not fire. It now counts acknowledged deliveries only.
- **The first CI deploys uploaded the runner's credentials file to Cloud Build.** `google-github-actions/auth`
  writes `gha-creds-*.json` into the checkout, and `gcloud builds submit .` sends everything `.gcloudignore`
  does not exclude. Found because every CI release was named `-dirty`. With keyless auth the file holds a
  token that dies with the job, not a key, and the image was clean (the Dockerfile copies only `ingest/`).
  The two archives were deleted, both ignore files now exclude the pattern, and `deploy.sh` prints what
  makes a release dirty. The same runs showed two plan problems, both fixed: no linux hashes in the
  provider lock file, and permanent dashboard drift.
- **A fresh network makes concurrent Spark batches fail once.** On the first CI deploy, four batches started
  together and three failed with "Failed to associate Dataproc firewall policy"; Airflow's retries started all
  of them within ten minutes. Self-healing, so it stays a known first-run effect rather than serialised startup.
- **Dataplex rejects OpenLineage datasets it has no namespace for.** Every lineage event got 400 with
  `iceberg://` names; Dataplex knows nothing of Iceberg tables in a BigLake REST catalog, but accepts the
  documented `custom` namespace. A lineage outage never failed a job (by design), so this showed only as warnings.
- **Deleting the VPC took 92 minutes** on Google's side after Cloud Run direct egress, with nothing attached, and
  blocked the next `make up` on the network's name. Networks now get a per-stack suffix: a replay never waits
  for the previous teardown.
- **An apply died with its client** (the machine's session ended mid-apply). Google finished creating the Connect
  cluster, but Terraform never recorded it, and the GCS state lock stayed held. Recovery:
  `terraform force-unlock <generation of default.tflock>`, since the GCS backend's lock id is the object
  generation, not the id inside the file. Then `terraform import` the orphan and apply again. Nothing was
  created twice.
- **Postgres refused to drop the database users at teardown:** a role that owns tables or holds grants cannot be
  dropped, so `terraform destroy` failed on all three Cloud SQL users. Deleting the instance removes them anyway,
  so they now use `deletion_policy = "ABANDON"`.
- **Kafka Connect left a network attachment in the subnet** after its cluster was deleted, which blocked the subnet
  indefinitely. `make down` now deletes attachments on this stack's subnet once no Connect cluster remains. The
  subnet also got the per-stack suffix the VPC already had.
- **Teardown is not one command's worth of guarantees:** the catalog refuses deletion while Spark-created
  tables exist (`scripts/drop_catalog.py` empties it), and Cloud Run's VPC egress holds a subnet IP for a while
  after the service is gone, so `make down` retries and exits non-zero if anything survives.
