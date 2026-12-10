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
        problem_support_bundle (problem_id, support_bundle_id, revision)
      VALUES
        ($2, $3, $4)
      ON CONFLICT
        (problem_id, support_bundle_id)
      DO
        NOTHING
      RETURNING
        problem_support_bundle.support_bundle_id
    )
SELECT
  count(*)
FROM
  inserted
