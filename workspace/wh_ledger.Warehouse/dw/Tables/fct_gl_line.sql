CREATE TABLE dw.fct_gl_line (
    period VARCHAR(7) NOT NULL,
    account_id VARCHAR(50) NOT NULL,
    debit_cents BIGINT NOT NULL,
    credit_cents BIGINT NOT NULL,
    balance_cents BIGINT NOT NULL
);
