WITH
v1 AS (
    SELECT v, pos
    FROM unnest(:vals1) WITH ORDINALITY AS x(v, pos)
),
v2 AS (
    SELECT v, pos
    FROM unnest(:vals2) WITH ORDINALITY AS x(v, pos)
),
inserted_1 AS (
    INSERT INTO test1 (value)
    SELECT v
    FROM v1
    RETURNING id, pos
),
inserted_2 AS (
    INSERT INTO test2 (value)
    SELECT v
    FROM v2
    RETURNING id, pos
)
INSERT INTO test3 (t1_id, t2_id)
SELECT
    i1.id,
    i2.id
FROM inserted_1 AS i1
JOIN inserted_2 AS i2
  ON i1.pos = i2.pos;
