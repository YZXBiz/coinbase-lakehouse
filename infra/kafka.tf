resource "google_managed_kafka_cluster" "main" {
  cluster_id = local.kafka_cluster_id
  location   = var.region

  # Smallest allowed cluster: 3 vCPU is the service minimum. Coinbase is ~20 msg/s, far below one vCPU.
  capacity_config {
    vcpu_count   = 3
    memory_bytes = 3221225472 # 3 GiB, the minimum of 1 GiB per vCPU
  }

  gcp_config {
    access_config {
      network_configs {
        subnet = google_compute_subnetwork.main.id
      }
    }
  }

  rebalance_config {
    mode = "AUTO_REBALANCE_ON_SCALE_UP"
  }

  depends_on = [google_project_service.apis]
}

resource "google_managed_kafka_topic" "raw" {
  topic_id           = local.topics.raw
  cluster            = google_managed_kafka_cluster.main.cluster_id
  location           = var.region
  partition_count    = 3 # key = product_id, so per-product order holds within a partition
  replication_factor = 3

  configs = {
    "retention.ms"        = tostring(7 * 24 * 3600 * 1000) # 7 days of replay for backfills after an outage
    "min.insync.replicas" = "2"
    "cleanup.policy"      = "delete"
  }
}

# Messages the ingester could not validate. Kept so a contract break is inspected, not silently dropped.
resource "google_managed_kafka_topic" "dlq" {
  topic_id           = local.topics.dlq
  cluster            = google_managed_kafka_cluster.main.cluster_id
  location           = var.region
  partition_count    = 1
  replication_factor = 3

  configs = {
    "retention.ms"        = tostring(14 * 24 * 3600 * 1000)
    "min.insync.replicas" = "2"
  }
}
