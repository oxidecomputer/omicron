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
        problem_revision
          (
            problem_id,
            revision,
            time_created,
            time_resolved,
            code,
            summary,
            description,
            action_required,
            resolution
          )
      VALUES
        ($2, $3, $4, DEFAULT, $5, $6, $7, $8, DEFAULT)
      ON CONFLICT
        (problem_id, revision)
      DO
        NOTHING
      RETURNING
        problem_revision.problem_id
    )
SELECT
  count(*)
FROM
  inserted
