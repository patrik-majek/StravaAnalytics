DROP TABLE IF EXISTS `stravaanalytics-518723.core.Activities`;

CREATE TABLE `stravaanalytics-518723.core.Activities` (
  ActivityId INT64 NOT NULL,
  GlobalActivityId STRING NOT NULL,
  ActivityName STRING,
  SportType STRING,
  WorkoutType INT64,
  WorkoutTag STRING,
  IsRace BOOL,
  StartDateUtc TIMESTAMP,
  StartDateLocal DATETIME,
  DistanceM FLOAT64,
  DistanceKm FLOAT64,
  MovingTimeS INT64,
  ElapsedTimeS INT64,
  ElevationGainM FLOAT64,
  AvgSpeedMps FLOAT64,
  AvgHrBpm FLOAT64,
  MaxHrBpm FLOAT64,
  IngestedAt TIMESTAMP NOT NULL,
  PRIMARY KEY (ActivityId) NOT ENFORCED
)
PARTITION BY DATE(StartDateLocal)
CLUSTER BY SportType AS
WITH Deduped AS (
  SELECT
    ActivityId,
    Payload,
    IngestedAt,
    ROW_NUMBER() OVER (PARTITION BY ActivityId ORDER BY IngestedAt DESC) AS RowNum
  FROM `stravaanalytics-518723.stg.RawActivities`
),
Parsed AS (
  SELECT
    ActivityId,
    CONCAT('strava:', CAST(ActivityId AS STRING)) AS GlobalActivityId,
    JSON_VALUE(Payload, '$.name') AS ActivityName,
    COALESCE(JSON_VALUE(Payload, '$.sport_type'), JSON_VALUE(Payload, '$.type')) AS SportType,
    SAFE_CAST(JSON_VALUE(Payload, '$.workout_type') AS INT64) AS WorkoutType,
    SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', JSON_VALUE(Payload, '$.start_date')) AS StartDateUtc,
    SAFE.PARSE_DATETIME('%Y-%m-%dT%H:%M:%SZ', JSON_VALUE(Payload, '$.start_date_local')) AS StartDateLocal,
    SAFE_CAST(JSON_VALUE(Payload, '$.distance') AS FLOAT64) AS DistanceM,
    ROUND(SAFE_CAST(JSON_VALUE(Payload, '$.distance') AS FLOAT64) / 1000, 3) AS DistanceKm,
    SAFE_CAST(JSON_VALUE(Payload, '$.moving_time') AS INT64) AS MovingTimeS,
    SAFE_CAST(JSON_VALUE(Payload, '$.elapsed_time') AS INT64) AS ElapsedTimeS,
    SAFE_CAST(JSON_VALUE(Payload, '$.total_elevation_gain') AS FLOAT64) AS ElevationGainM,
    SAFE_CAST(JSON_VALUE(Payload, '$.average_speed') AS FLOAT64) AS AvgSpeedMps,
    SAFE_CAST(JSON_VALUE(Payload, '$.average_heartrate') AS FLOAT64) AS AvgHrBpm,
    SAFE_CAST(JSON_VALUE(Payload, '$.max_heartrate') AS FLOAT64) AS MaxHrBpm,
    IngestedAt
  FROM Deduped
  WHERE RowNum = 1
)
SELECT
  ActivityId,
  GlobalActivityId,
  ActivityName,
  SportType,
  WorkoutType,
  CASE WorkoutType
    WHEN 1 THEN 'Race'
    WHEN 2 THEN 'Long Run'
    WHEN 3 THEN 'Workout'
    WHEN 11 THEN 'Race'
    WHEN 12 THEN 'Workout'
    ELSE 'Default'
  END AS WorkoutTag,
  WorkoutType IN (1, 11) AS IsRace,
  StartDateUtc,
  StartDateLocal,
  DistanceM,
  DistanceKm,
  MovingTimeS,
  ElapsedTimeS,
  ElevationGainM,
  AvgSpeedMps,
  AvgHrBpm,
  MaxHrBpm,
  IngestedAt
FROM Parsed;