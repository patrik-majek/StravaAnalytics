MERGE `stravaanalytics-518723.core.Activities` AS T
USING (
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
  ),
  Enriched AS (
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
    FROM Parsed
  )
  SELECT
    ActivityId,
    GlobalActivityId,
    ActivityName,
    SportType,
    WorkoutType,
    WorkoutTag,
    IsRace,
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
    TO_HEX(SHA256(TO_JSON_STRING(STRUCT(
      ActivityName, SportType, WorkoutType, WorkoutTag, IsRace,
      StartDateUtc, StartDateLocal, DistanceM, DistanceKm,
      MovingTimeS, ElapsedTimeS, ElevationGainM, AvgSpeedMps,
      AvgHrBpm, MaxHrBpm
    )))) AS RowHash,
    1 AS IsActive,
    IngestedAt
  FROM Enriched
) AS S
ON T.ActivityId = S.ActivityId
WHEN MATCHED AND (
  T.RowHash != S.RowHash
  OR T.RowHash IS NULL
  OR T.IsActive != 1
  OR T.IsActive IS NULL
) THEN
  UPDATE SET
    T.GlobalActivityId = S.GlobalActivityId,
    T.ActivityName = S.ActivityName,
    T.SportType = S.SportType,
    T.WorkoutType = S.WorkoutType,
    T.WorkoutTag = S.WorkoutTag,
    T.IsRace = S.IsRace,
    T.StartDateUtc = S.StartDateUtc,
    T.StartDateLocal = S.StartDateLocal,
    T.DistanceM = S.DistanceM,
    T.DistanceKm = S.DistanceKm,
    T.MovingTimeS = S.MovingTimeS,
    T.ElapsedTimeS = S.ElapsedTimeS,
    T.ElevationGainM = S.ElevationGainM,
    T.AvgSpeedMps = S.AvgSpeedMps,
    T.AvgHrBpm = S.AvgHrBpm,
    T.MaxHrBpm = S.MaxHrBpm,
    T.RowHash = S.RowHash,
    T.IsActive = S.IsActive,
    T.IngestedAt = S.IngestedAt
WHEN NOT MATCHED BY TARGET THEN
  INSERT (
    ActivityId, GlobalActivityId, ActivityName, SportType, WorkoutType, WorkoutTag, IsRace,
    StartDateUtc, StartDateLocal, DistanceM, DistanceKm, MovingTimeS, ElapsedTimeS,
    ElevationGainM, AvgSpeedMps, AvgHrBpm, MaxHrBpm, RowHash, IsActive, IngestedAt
  )
  VALUES (
    S.ActivityId, S.GlobalActivityId, S.ActivityName, S.SportType, S.WorkoutType, S.WorkoutTag, S.IsRace,
    S.StartDateUtc, S.StartDateLocal, S.DistanceM, S.DistanceKm, S.MovingTimeS, S.ElapsedTimeS,
    S.ElevationGainM, S.AvgSpeedMps, S.AvgHrBpm, S.MaxHrBpm, S.RowHash, S.IsActive, S.IngestedAt
  );