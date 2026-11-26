CREATE SECURITY POLICY rls.account_policy
ADD FILTER PREDICATE rls.fn_account_filter(account_id)
ON dw.fct_gl_line
WITH (STATE = ON, SCHEMABINDING = ON);
