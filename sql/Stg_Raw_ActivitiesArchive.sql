CREATE TABLE IF NOT EXISTS `stravaanalytics-518723.stg.RawActivitiesArchive` (
  ActivityId INT64 NOT NULL,
  Payload JSON NOT NULL,
  IngestedAt TIMESTAMP NOT NULL,
  SourceName STRING NOT NULL,
  SourceType STRING NOT NULL
)
PARTITION BY DATE(IngestedAt)
CLUSTER BY ActivityId;