-- 1. Trigger function: blocks UPDATE and DELETE
CREATE OR REPLACE FUNCTION prevent_ledger_entry_modification()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'ledger_entries is append-only: % operations are forbidden on entry id %',
        TG_OP, OLD.id
        USING ERRCODE = 'integrity_constraint_violation';
END;
$$ LANGUAGE plpgsql;

-- 2. Attach trigger (DROP first so this script is safe to re-run)
DROP TRIGGER IF EXISTS trg_ledger_entries_immutable ON ledger_entries;

CREATE TRIGGER trg_ledger_entries_immutable
    BEFORE UPDATE OR DELETE ON ledger_entries
FOR EACH ROW
EXECUTE FUNCTION prevent_ledger_entry_modification();