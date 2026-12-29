DO $$
DECLARE
    grantee_role text;
BEGIN
    FOR grantee_role IN
        SELECT DISTINCT r.rolname FROM pg_class c
        CROSS JOIN LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid=a.grantee
        WHERE c.oid='dispatch_epochs'::regclass AND a.grantee<>c.relowner
    LOOP
        EXECUTE format('REVOKE INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES ON dispatch_epochs FROM %I', grantee_role);
    END LOOP;
END
$$;
