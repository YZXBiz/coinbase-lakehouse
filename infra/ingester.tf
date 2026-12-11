resource "google_artifact_registry_repository" "images" {
  repository_id = "${var.prefix}-images"
  location      = var.region
  format        = "DOCKER"
  depends_on    = [google_project_service.apis]

  cleanup_policies {
    id     = "keep-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 5
    }
  }
}

# Created only once an image exists (`make up` builds it after the registry is ready).
resource "google_cloud_run_v2_service" "ingester" {
  count               = var.ingester_image == "" ? 0 : 1
  name                = "${var.prefix}-ingester"
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_INTERNAL_ONLY"
  deletion_protection = false

  template {
    service_account = google_service_account.ingester.email

    # Exactly one instance: a second one would double every trade (dedup would hide it, but it is waste).
    scaling {
      min_instance_count = 1
      max_instance_count = 1
    }

    # Direct VPC egress: Kafka's private endpoints go through the VPC, Coinbase through Cloud NAT.
    vpc_access {
      egress = "ALL_TRAFFIC"
      network_interfaces {
        network    = google_compute_network.main.id
        subnetwork = google_compute_subnetwork.main.id
      }
    }

    containers {
      image = var.ingester_image

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
        # The websocket must be read continuously, not only while serving a request.
        cpu_idle          = false
        startup_cpu_boost = true
      }

      env {
        name  = "KAFKA_BOOTSTRAP"
        value = local.kafka_bootstrap
      }
      env {
        name  = "TOPIC_RAW"
        value = local.topics.raw
      }
      env {
        name  = "TOPIC_DLQ"
        value = local.topics.dlq
      }
      env {
        name  = "PRODUCTS"
        value = var.products
      }

      startup_probe {
        http_get {
          path = "/healthz"
        }
        period_seconds    = 5
        failure_threshold = 12
      }

      # Restart the instance if no trade has been published for a while (stuck socket, auth failure).
      liveness_probe {
        http_get {
          path = "/healthz"
        }
        period_seconds    = 30
        failure_threshold = 4
      }
    }
  }

  depends_on = [
    google_project_iam_member.workloads,
    google_managed_kafka_topic.raw,
    google_managed_kafka_topic.dlq,
    google_compute_router_nat.main,
  ]
}

# The marts batches run in a custom image from this registry (analytics/Dockerfile).
resource "google_artifact_registry_repository_iam_member" "spark_reads_images" {
  location   = google_artifact_registry_repository.images.location
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.reader"
  member     = google_service_account.spark.member
}
