-- Dataset location: EU (must match stg, core, and rpt datasets)
CREATE TABLE IF NOT EXISTS `stg.RawActivities` (
  ActivityId INT64 NOT NULL,
  Payload JSON NOT NULL,
  IngestedAt TIMESTAMP NOT NULL,
  SourceName STRING NOT NULL,
  SourceType STRING NOT NULL
)
CLUSTER BY ActivityId;