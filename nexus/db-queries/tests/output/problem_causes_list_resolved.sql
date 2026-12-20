SELECT
  problem_causality.cause_id,
  problem_causality.cause_revision,
  problem_causality.consequence_id,
  problem_causality.consequence_revision,
  problem_causality.reason,
  problem.time_deleted,
  problem_revision.time_resolved
FROM
  (problem_causality INNER JOIN problem ON problem.id = problem_causality.cause_id)
  INNER JOIN problem_revision ON
      problem_revision.problem_id = problem.id
      AND problem_revision.revision = problem.current_revision
WHERE
  (
    (problem_causality.consequence_id = $1 AND problem_causality.consequence_revision <= $2)
    AND (
        (problem.time_deleted IS NOT NULL)
        OR problem_causality.cause_revision <= problem.current_revision
      )
  )
  AND (problem_revision.time_resolved IS NOT NULL)
ORDER BY
  problem_causality.cause_id ASC
LIMIT
  $3
