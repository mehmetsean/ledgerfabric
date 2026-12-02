CREATE FUNCTION rls.fn_account_filter(@account_id AS VARCHAR(50))
    RETURNS TABLE
WITH SCHEMABINDING
AS
    RETURN SELECT 1 AS allowed
    FROM rls.account_access AS a
    WHERE a.user_name = USER_NAME()
        AND (a.account_id = @account_id OR a.account_id = '*');
