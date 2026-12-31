variable "build_submitter" {
  type        = string
  description = "IAM member allowed to submit builds as the commerce build identity."
}

resource "google_service_account_iam_member" "build_submitter" {
  service_account_id = google_service_account.build.name
  role               = "roles/iam.serviceAccountUser"
  member             = var.build_submitter
}
