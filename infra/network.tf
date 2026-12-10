# Own VPC so nothing here touches the network of other stacks in the project.
resource "google_compute_network" "main" {
  name                    = "${var.prefix}-vpc"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.apis]
}

resource "google_compute_subnetwork" "main" {
  name          = "${var.prefix}-subnet"
  network       = google_compute_network.main.id
  region        = var.region
  ip_cidr_range = "10.20.0.0/20"

  # Serverless Spark nodes have no external IPs and reach Google APIs through this.
  private_ip_google_access = true
}

# Serverless Spark driver and executors talk to each other on arbitrary ports.
resource "google_compute_firewall" "internal" {
  name          = "${var.prefix}-allow-internal"
  network       = google_compute_network.main.id
  direction     = "INGRESS"
  source_ranges = [google_compute_subnetwork.main.ip_cidr_range]

  allow {
    protocol = "all"
  }
}

# Outbound internet for Spark (Maven packages) and the ingester (Coinbase websocket).
resource "google_compute_router" "main" {
  name    = "${var.prefix}-router"
  network = google_compute_network.main.id
  region  = var.region
}

resource "google_compute_router_nat" "main" {
  name                               = "${var.prefix}-nat"
  router                             = google_compute_router.main.name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"

  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}
