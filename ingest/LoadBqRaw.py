import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from google.cloud import bigquery

STRAVA_TOKEN_URL = "https://www.strava.com/oauth/token"
STRAVA_ACTIVITIES_URL = "https://www.strava.com/api/v3/athlete/activities"
REPO_ROOT = Path(__file__).resolve().parent.parent
MERGE_SQL_PATH = REPO_ROOT / "sql" / "Core_Merge_Activities.sql"


def get_env_required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def is_full_backfill() -> bool:
    return os.environ.get("FULL_BACKFILL", "").strip().lower() in {"1", "true", "yes"}


def refresh_strava_access_token() -> str:
    client_id = get_env_required("STRAVA_CLIENT_ID")
    client_secret = get_env_required("STRAVA_CLIENT_SECRET")
    refresh_token = get_env_required("STRAVA_REFRESH_TOKEN")

    resp = requests.post(
        STRAVA_TOKEN_URL,
        data={
            "client_id": client_id,
            "client_secret": client_secret,
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
        },
        timeout=30,
    )
    resp.raise_for_status()
    payload = resp.json()
    access_token = payload.get("access_token")
    if not access_token:
        raise RuntimeError("Strava token response did not include access_token.")
    return access_token


def get_incremental_after_epoch(
    client: bigquery.Client,
    project_id: str,
    location: str,
    lookback_seconds: int = 86400,
) -> int:
    table_fqn = f"`{project_id}.stg.RawActivities`"
    sql = f"""
    SELECT
      CAST(
        UNIX_SECONDS(
          TIMESTAMP_SUB(
            MAX(SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', JSON_VALUE(Payload, '$.start_date'))),
            INTERVAL @lookback_seconds SECOND
          )
        ) AS INT64
      ) AS after_epoch
    FROM {table_fqn}
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("lookback_seconds", "INT64", lookback_seconds)
        ]
    )
    rows = list(client.query(sql, location=location, job_config=job_config).result())
    if not rows or rows[0].after_epoch is None:
        return 0
    return max(0, int(rows[0].after_epoch))


def fetch_strava_activities(access_token: str, after_epoch: int) -> list[dict[str, Any]]:
    headers = {"Authorization": f"Bearer {access_token}"}
    activities: list[dict[str, Any]] = []
    page = 1
    per_page = 200

    while True:
        params = {"per_page": per_page, "page": page}
        if after_epoch > 0:
            params["after"] = after_epoch

        resp = requests.get(
            STRAVA_ACTIVITIES_URL,
            headers=headers,
            params=params,
            timeout=30,
        )
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            time.sleep(retry_after)
            continue

        resp.raise_for_status()
        batch = resp.json()
        if not batch:
            break

        activities.extend(batch)
        if len(batch) < per_page:
            break
        page += 1

    print(f"Fetched {len(activities)} activities (after={after_epoch}).")
    return activities


def append_raw_activities(
    client: bigquery.Client,
    project_id: str,
    location: str,
    activities: list[dict[str, Any]],
    ingested_at: str,
) -> None:
    client.delete_table(f"{project_id}.stg._RawActivitiesStage", not_found_ok=True)

    target_table = f"{project_id}.stg.RawActivities"
    batch_size = 200

    merge_sql = f"""
    MERGE `{target_table}` AS T
    USING (
      SELECT
        CAST(JSON_VALUE(item, '$.ActivityId') AS INT64) AS ActivityId,
        SAFE.PARSE_JSON(JSON_QUERY(item, '$.Payload')) AS Payload,
        TIMESTAMP(JSON_VALUE(item, '$.IngestedAt')) AS IngestedAt
      FROM UNNEST(@activities) AS item
    ) AS S
    ON T.ActivityId = S.ActivityId AND T.IngestedAt = S.IngestedAt
    WHEN NOT MATCHED THEN
      INSERT (ActivityId, Payload, IngestedAt)
      VALUES (S.ActivityId, S.Payload, S.IngestedAt);
    """

    for i in range(0, len(activities), batch_size):
        chunk = activities[i : i + batch_size]
        rows = [
            json.dumps(
                {
                    "ActivityId": int(act["id"]),
                    "Payload": act,
                    "IngestedAt": ingested_at,
                },
                separators=(",", ":"),
                ensure_ascii=False,
            )
            for act in chunk
        ]

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ArrayQueryParameter("activities", "STRING", rows)
            ]
        )
        client.query(merge_sql, location=location, job_config=job_config).result()

    print(f"Appended snapshot ({ingested_at}, {len(activities)} rows) into {target_table}.")


def rotate_and_trim_staging(
    client: bigquery.Client,
    project_id: str,
    location: str,
) -> None:
    archive_sql = f"""
    MERGE `{project_id}.stg.RawActivitiesArchive` AS T
    USING (
      WITH Ranked AS (
        SELECT
          ActivityId,
          Payload,
          IngestedAt,
          DENSE_RANK() OVER (ORDER BY IngestedAt DESC) AS ingest_rank
        FROM `{project_id}.stg.RawActivities`
      )
      SELECT ActivityId, Payload, IngestedAt
      FROM Ranked
      WHERE ingest_rank > 2
    ) AS S
    ON T.ActivityId = S.ActivityId AND T.IngestedAt = S.IngestedAt
    WHEN NOT MATCHED THEN
      INSERT (ActivityId, Payload, IngestedAt)
      VALUES (S.ActivityId, S.Payload, S.IngestedAt);
    """

    trim_stg_sql = f"""
    DELETE FROM `{project_id}.stg.RawActivities`
    WHERE IngestedAt IN (
      SELECT DISTINCT IngestedAt
      FROM (
        SELECT
          IngestedAt,
          DENSE_RANK() OVER (ORDER BY IngestedAt DESC) AS ingest_rank
        FROM `{project_id}.stg.RawActivities`
      )
      WHERE ingest_rank > 2
    );
    """

    trim_archive_sql = f"""
    DELETE FROM `{project_id}.stg.RawActivitiesArchive`
    WHERE IngestedAt IN (
      SELECT DISTINCT IngestedAt
      FROM (
        SELECT
          IngestedAt,
          DENSE_RANK() OVER (ORDER BY IngestedAt DESC) AS ingest_rank
        FROM `{project_id}.stg.RawActivitiesArchive`
      )
      WHERE ingest_rank > 4
    );
    """

    for sql in (archive_sql, trim_stg_sql, trim_archive_sql):
        client.query(sql, location=location).result()

    print("Rotated stg.RawActivities (keep 2) -> RawActivitiesArchive (keep 4).")


def run_core_merge(client: bigquery.Client, project_id: str, location: str) -> None:
    sql = MERGE_SQL_PATH.read_text(encoding="utf-8")
    sql = sql.replace("stravaanalytics-518723", project_id)
    client.query(sql, location=location).result()
    print("Executed core.Activities upsert merge.")


def soft_delete_missing_on_full_backfill(
    client: bigquery.Client,
    project_id: str,
    location: str,
) -> None:
    sql = f"""
    UPDATE `{project_id}.core.Activities` AS T
    SET T.IsActive = 0
    WHERE T.IsActive != 0
      AND T.ActivityId NOT IN (
        SELECT DISTINCT ActivityId
        FROM `{project_id}.stg.RawActivities`
      );
    """
    client.query(sql, location=location).result()
    print("Applied full-backfill soft delete (IsActive = 0) for missing activities.")


def main() -> None:
    project_id = os.environ.get("GCP_PROJECT_ID", "stravaanalytics-518723").strip()
    location = os.environ.get("BQ_LOCATION", "europe-west4").strip()
    full_backfill = is_full_backfill()

    bq_client = bigquery.Client(project=project_id, location=location)
    access_token = refresh_strava_access_token()

    after_epoch = 0 if full_backfill else get_incremental_after_epoch(bq_client, project_id, location)
    activities = fetch_strava_activities(access_token, after_epoch=after_epoch)
    if not activities:
        print("No new activities to ingest.")
        return

    ingested_at = datetime.now(timezone.utc).isoformat()
    append_raw_activities(bq_client, project_id, location, activities, ingested_at)
    rotate_and_trim_staging(bq_client, project_id, location)
    run_core_merge(bq_client, project_id, location)

    if full_backfill:
        soft_delete_missing_on_full_backfill(bq_client, project_id, location)


if __name__ == "__main__":
    main()