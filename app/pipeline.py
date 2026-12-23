from datetime import datetime, timezone
import json
import os
from typing import Any
import httpx
from google.cloud import bigquery, storage

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_VARS = (
    "temperature_2m,relative_humidity_2m,precipitation,"
    "wind_speed_10m,weather_code"
)

def fetch_city_weather(city: dict[str, Any], client: httpx.Client) -> dict[str, Any]:
    params = {
        "latitude": city["lat"],
        "longitude": city["lon"],
        "hourly": HOURLY_VARS,
        "forecast_days": 3,
        "timezone": "UTC",
    }
    resp = client.get(OPEN_METEO_URL, params=params, timeout=20.0)
    resp.raise_for_status()
    return resp.json()

def upload_raw_json(
    storage_client: storage.Client,
    bucket_name: str,
    city_id: str,
    run_dt: datetime,
    payload: dict[str, Any],
) -> str:
    date_str = run_dt.strftime("%Y-%m-%d")
    hour_str = run_dt.strftime("%H")
    stamp = run_dt.strftime("%Y%m%dT%H%M%SZ")
    blob_path = f"raw/weather/dt={date_str}/run={hour_str}/{city_id}_{stamp}.json"

    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(blob_path)
    blob.upload_from_string(
        json.dumps(payload, ensure_ascii=False),
        content_type="application/json",
    )
    return f"gs://{bucket_name}/{blob_path}"

def normalize_rows(
    city: dict[str, Any],
    payload: dict[str, Any],
    run_dt: datetime,
    gcs_uri: str,
) -> list[dict[str, Any]]:
    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])
    temps = hourly.get("temperature_2m", [])
    humidity = hourly.get("relative_humidity_2m", [])
    precip = hourly.get("precipitation", [])
    wind = hourly.get("wind_speed_10m", [])
    codes = hourly.get("weather_code", [])

    run_iso = run_dt.isoformat()
    rows: list[dict[str, Any]] = []

    for i, t in enumerate(times):
        forecast_dt = datetime.fromisoformat(t).replace(tzinfo=timezone.utc)
        lead_hours = int((forecast_dt - run_dt).total_seconds() // 3600)
        rows.append({
            "city_id": city["id"],
            "city_name": city["name"],
            "country": city["country"],
            "latitude": city["lat"],
            "longitude": city["lon"],
            "run_timestamp": run_iso,
            "forecast_time": forecast_dt.isoformat(),
            "lead_hours": lead_hours,
            "temperature_c": temps[i] if i < len(temps) else None,
            "relative_humidity_pct": humidity[i] if i < len(humidity) else None,
            "precipitation_mm": precip[i] if i < len(precip) else None,
            "wind_speed_kmh": wind[i] if i < len(wind) else None,
            "weather_code": codes[i] if i < len(codes) else None,
            "source_gcs_uri": gcs_uri,
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        })
    return rows

def merge_into_history(bq_client: bigquery.Client, project_id: str, dataset: str) -> None:
    sql = f"""
    MERGE `{project_id}.{dataset}.weather_forecast_history` AS T
    USING `{project_id}.{dataset}.weather_staging` AS S
    ON T.city_id = S.city_id
       AND T.forecast_time = S.forecast_time
       AND T.run_timestamp = S.run_timestamp
    WHEN MATCHED THEN
      UPDATE SET
        temperature_c = S.temperature_c,
        relative_humidity_pct = S.relative_humidity_pct,
        precipitation_mm = S.precipitation_mm,
        wind_speed_kmh = S.wind_speed_kmh,
        weather_code = S.weather_code,
        source_gcs_uri = S.source_gcs_uri,
        ingested_at = S.ingested_at
    WHEN NOT MATCHED THEN
      INSERT (
        city_id,
        city_name,
        country,
        latitude,
        longitude,
        run_timestamp,
        forecast_time,
        lead_hours,
        temperature_c,
        relative_humidity_pct,
        precipitation_mm,
        wind_speed_kmh,
        weather_code,
        source_gcs_uri,
        ingested_at
      )
      VALUES (
        CAST(S.city_id AS STRING),
        CAST(S.city_name AS STRING),
        CAST(S.country AS STRING),
        CAST(S.latitude AS FLOAT64),
        CAST(S.longitude AS FLOAT64),
        CAST(S.run_timestamp AS TIMESTAMP),
        CAST(S.forecast_time AS TIMESTAMP),
        CAST(S.lead_hours AS INT64),
        CAST(S.temperature_c AS FLOAT64),
        CAST(S.relative_humidity_pct AS FLOAT64),
        CAST(S.precipitation_mm AS FLOAT64),
        CAST(S.wind_speed_kmh AS FLOAT64),
        CAST(S.weather_code AS INT64),
        CAST(S.source_gcs_uri AS STRING),
        CAST(S.ingested_at AS TIMESTAMP)
      )
    """
    bq_client.query(sql).result()

def run_pipeline(cities: list[dict[str, Any]]) -> dict[str, Any]:
    project_id = os.environ["PROJECT_ID"]
    bucket_name = os.environ["BUCKET_NAME"]
    dataset = os.environ.get("BQ_DATASET", "weather_monitoring")

    run_dt = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    storage_client = storage.Client(project=project_id)
    bq_client = bigquery.Client(project=project_id)

    all_rows: list[dict[str, Any]] = []
    uploaded_files: list[str] = []

    with httpx.Client() as http_client:
        for city in cities:
            payload = fetch_city_weather(city, http_client)
            gcs_uri = upload_raw_json(storage_client, bucket_name, city["id"], run_dt, payload)
            uploaded_files.append(gcs_uri)
            all_rows.extend(normalize_rows(city, payload, run_dt, gcs_uri))

    staging_table = f"{project_id}.{dataset}.weather_staging"
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )
    bq_client.load_table_from_json(all_rows, staging_table, job_config=job_config).result()
    merge_into_history(bq_client, project_id, dataset)

    return {
        "run_timestamp": run_dt.isoformat(),
        "cities_processed": len(cities),
        "rows_staged": len(all_rows),
        "files_uploaded": len(uploaded_files),
    }
