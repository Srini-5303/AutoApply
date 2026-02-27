import os
import json
import uuid
import requests
from datetime import datetime, timezone
from google.cloud import storage, bigquery

PROJECT_ID   = os.getenv("GCP_PROJECT_ID", "autoapply-488422")
BUCKET_NAME  = os.getenv("GCS_BUCKET",     "auto-apply")
DATASET      = "autoapply"
TABLE        = "job"
REMOTIVE_URL = "https://remotive.com/api/remote-jobs"

storage_client = storage.Client()
bq_client      = bigquery.Client()

# ── Step 1: Fetch from Remotive API ───────────────────────────────────────────
def fetch_jobs(category: str = "software-dev", limit: int = 100) -> list[dict]:
    print(f" Fetching jobs from Remotive (category={category})...")
    resp = requests.get(REMOTIVE_URL, params={"category": category, "limit": limit})
    resp.raise_for_status()
    jobs = resp.json().get("jobs", [])
    print(f"    Fetched {len(jobs)} jobs")
    return jobs

# ── Step 2: Normalize raw job record ─────────────────────────────────────────
def normalize(job: dict) -> dict:
    return {
        "id":          str(job.get("id", uuid.uuid4())),
        "title":       job.get("title", ""),
        "company":     job.get("company_name", ""),
        "location":    job.get("candidate_required_location", "Worldwide"),
        "description": job.get("description", "")[:5000],  # cap at 5000 chars
        "tags":        ", ".join(job.get("tags", [])),
        "url":         job.get("url", ""),
        "salary":      job.get("salary", ""),
        "job_type":    job.get("job_type", ""),
        "scraped_at":  datetime.now(timezone.utc).isoformat(),
        "source":      "remotive",
    }

# ── Step 3: Upload raw JSON to GCS ───────────────────────────────────────────
def upload_to_gcs(jobs: list[dict]) -> str:
    timestamp  = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    blob_name  = f"raw/remotive/{timestamp}.json"
    bucket     = storage_client.bucket(BUCKET_NAME)
    blob       = bucket.blob(blob_name)

    blob.upload_from_string(
        json.dumps(jobs, indent=2),
        content_type="application/json"
    )
    gcs_path = f"gs://{BUCKET_NAME}/{blob_name}"
    print(f"   Uploaded raw data → {gcs_path}")
    return gcs_path

# ── Step 4: Insert normalized records into BigQuery ──────────────────────────
def insert_to_bigquery(jobs: list[dict]) -> int:
    table_ref = f"{PROJECT_ID}.{DATASET}.{TABLE}"
    # Deduplicate by job id — skip jobs already in BQ
    existing = {
        row.id for row in bq_client.query(
            f"SELECT id FROM `{table_ref}`"
        ).result()
    }
    new_jobs = [j for j in jobs if j["id"] not in existing]

    if not new_jobs:
        print("    No new jobs to insert (all already in BigQuery)")
        return 0

    errors = bq_client.insert_rows_json(table_ref, new_jobs)
    if errors:
        raise RuntimeError(f"BigQuery insert errors: {errors}")

    print(f"  Inserted {len(new_jobs)} new jobs into BigQuery")
    return len(new_jobs)

# ── Main Pipeline ─────────────────────────────────────────────────────────────
def run_pipeline(category: str = "software-dev", limit: int = 100):
    print("\n Starting scrape pipeline...")

    raw_jobs    = fetch_jobs(category, limit)
    norm_jobs   = [normalize(j) for j in raw_jobs]

    print(f"\n Uploading to GCS...")
    gcs_path    = upload_to_gcs(norm_jobs)

    # Display jobs before pushing to BigQuery
    print("\n Jobs to be inserted:")
    print("-" * 60)
    for i, job in enumerate(norm_jobs, 1):
        print(f"{i}. {job['title']} @ {job['company']}")
        print(f"    {job['location']}")
        print(f"     {job['tags']}")
        print(f"    {job['url']}")
        print()

    print(f"\n Inserting into BigQuery...")
    inserted    = insert_to_bigquery(norm_jobs)

    print(f"\n Pipeline complete — {inserted} new jobs stored")
    return {"gcs_path": gcs_path, "inserted": inserted}

if __name__ == "__main__":
    run_pipeline()