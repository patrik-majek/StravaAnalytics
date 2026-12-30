SELECT
  ActivityId,
  IsActive
FROM {{ ref('Activities') }}
WHERE IsActive NOT IN (0, 1)