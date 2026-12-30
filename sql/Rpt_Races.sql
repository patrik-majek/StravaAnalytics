CREATE OR REPLACE VIEW `stravaanalytics-518723.rpt.Races` AS
SELECT
  ActivityId,
  GlobalActivityId,
  ActivityName,
  SportType,
  WorkoutTag,
  StartDateLocal,
  DistanceKm,
  ROUND(MovingTimeS / 60.0, 2) AS MovingMinutes,
  ElevationGainM,
  AvgHrBpm,
  MaxHrBpm,
  ROUND(SAFE_DIVIDE(MovingTimeS / 60.0, NULLIF(DistanceKm, 0)), 2) AS PaceMinPerKm
FROM `stravaanalytics-518723.core.Activities`
WHERE IsActive = 1
  AND IsRace = TRUE;