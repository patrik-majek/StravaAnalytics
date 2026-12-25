import json
import os
import time
from datetime import datetime, timezone
from typing import Any

import requests
from google.cloud import bigquery

STRAVA_TOKEN_URL = "https://www.strava.com/oauth/token"
STRAVA_ACTIVITIES_URL = "https://www.strava.com/api/v3/athlete/activities"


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


def merge_raw_activities(
    client: bigquery.Client,
    project_id: str,
    location: str,
    activities: list[dict[str, Any]],
) -> None:
    client.delete_table(f"{project_id}.stg._RawActivitiesStage", not_found_ok=True)

    target_table = f"{project_id}.stg.RawActivities"
    ingested_at = datetime.now(timezone.utc).isoformat()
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
    ON T.ActivityId = S.ActivityId
    WHEN MATCHED THEN
      UPDATE SET
        T.Payload = S.Payload,
        T.IngestedAt = S.IngestedAt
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

    print(f"Merged {len(activities)} rows into {target_table} ({location}).")


def main() -> None:
    project_id = os.environ.get("GCP_PROJECT_ID", "stravaanalytics-518723").strip()
    location = os.environ.get("BQ_LOCATION", "europe-west4").strip()

    bq_client = bigquery.Client(project=project_id, location=location)
    access_token = refresh_strava_access_token()

    if is_full_backfill():
        after_epoch = 0
    else:
        after_epoch = get_incremental_after_epoch(bq_client, project_id, location)

    activities = fetch_strava_activities(access_token, after_epoch=after_epoch)
    if not activities:
        print("No new activities to merge.")
        return

    merge_raw_activities(
        bq_client,
        project_id=project_id,
        location=location,
        activities=activities,
    )


if __name__ == "__main__":
    main()