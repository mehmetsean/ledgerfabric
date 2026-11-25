-- trigger, FOR XML and CREATE USER in a comment
/* SET ROWCOUNT 5; /* nested */ CREATE SYNONYM x FOR y; */
CREATE TABLE dw.t (
    a INT NOT NULL,
    b VARCHAR(20),
    CONSTRAINT pk_t PRIMARY KEY NONCLUSTERED (a) NOT ENFORCED,
    CONSTRAINT uq_t UNIQUE (b) NOT ENFORCED
);
SELECT 'CREATE TRIGGER in a string' AS note, [vector] FROM dw.t;
WITH one AS (SELECT a FROM dw.t), two AS (SELECT a FROM one) SELECT a FROM two;
