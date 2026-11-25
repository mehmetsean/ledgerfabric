CREATE TRIGGER dw.trg_audit ON dw.dim_account AFTER INSERT AS SELECT 1;
