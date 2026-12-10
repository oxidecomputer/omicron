WITH
  problem_exists
    AS MATERIALIZED (
      SELECT
        CAST(
          IF(
            EXISTS(
              SELECT
                problem.id
              FROM
                problem
              WHERE
                problem.id = $1 AND (problem.time_deleted IS NULL)
            ),
            'TRUE',
            'problem-not-found'
          )
            AS BOOL
        )
    ),
  inserted
    AS (
      INSERT
      INTO
        problem_alert (problem_id, alert_id, revision)
      VALUES
        ($2, $3, $4)
      ON CONFLICT
        (problem_id, alert_id)
      DO
        NOTHING
      RETURNING
        problem_alert.alert_id
    )
SELECT
  count(*)
FROM
  inserted
