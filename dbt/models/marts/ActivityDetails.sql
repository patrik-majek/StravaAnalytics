SELECT
  ActivityId, GlobalActivityId, ActivityName, SportType, WorkoutType, WorkoutTag, IsRace,
  StartDateUtc, StartDateLocal,
  DATE(StartDateLocal) AS ActivityDate,
  DATE_TRUNC(DATE(StartDateLocal), ISOWEEK) AS WeekStart,
  DATE_TRUNC(DATE(StartDateLocal), MONTH) AS MonthStart,
  EXTRACT(YEAR FROM StartDateLocal) AS ActivityYear,
  DistanceM, DistanceKm, MovingTimeS, ElapsedTimeS,
  ROUND(MovingTimeS / 60.0, 2) AS MovingMinutes,
  ROUND(MovingTimeS / 3600.0, 2) AS MovingHours,
  ElevationGainM, AvgSpeedMps,
  ROUND(AvgSpeedMps * 3.6, 2) AS AvgSpeedKmh,
  ROUND(SAFE_DIVIDE(MovingTimeS / 60.0, NULLIF(DistanceKm, 0)), 2) AS PaceMinPerKm,
  AvgHrBpm, MaxHrBpm, IngestedAt
FROM {{ ref('Activities') }}
WHERE IsActive = 1