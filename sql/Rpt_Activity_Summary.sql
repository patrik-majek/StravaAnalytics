CREATE OR REPLACE VIEW `stravaanalytics-518723.rpt.ActivitySummary` AS
SELECT
  DATE_TRUNC(DATE(StartDateLocal), ISOWEEK) AS WeekStart,
  DATE_TRUNC(DATE(StartDateLocal), MONTH) AS MonthStart,
  SportType,
  COUNT(*) AS ActivitiesCount,
  COUNTIF(IsRace) AS RaceCount,
  ROUND(SUM(DistanceKm), 2) AS TotalDistanceKm,
  ROUND(SUM(MovingTimeS) / 3600.0, 2) AS MovingHours,
  ROUND(SUM(ElevationGainM), 1) AS TotalElevationGainM,
  ROUND(AVG(AvgHrBpm), 1) AS AvgHrBpm,
  ROUND(AVG(SAFE_DIVIDE(MovingTimeS / 60.0, NULLIF(DistanceKm, 0))), 2) AS AvgPaceMinPerKm
FROM `stravaanalytics-518723.core.Activities`
WHERE IsActive = 1
GROUP BY 1, 2, 3;