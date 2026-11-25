WITH walk (n) AS (
    SELECT 1
    UNION ALL
    SELECT n + 1 FROM walk WHERE n < 10
)
SELECT n FROM walk;
