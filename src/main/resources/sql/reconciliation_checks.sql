WITH ledger_totals AS (
    SELECT
        account_id,
        COALESCE(
                SUM(
                        CASE
                            WHEN entry_type = 'CREDIT' THEN amount
                            WHEN entry_type = 'DEBIT'  THEN -amount
                            ELSE 0
                            END
                ),
                0.00
        ) AS ledger_balance
    FROM ledger_entries
    GROUP BY account_id
)
SELECT
    a.id AS account_id,
    a.owner_name,
    a.balance AS stored_balance,
    COALESCE(lt.ledger_balance, 0.00) AS ledger_balance,
    a.balance - COALESCE(lt.ledger_balance, 0.00) AS drift
FROM accounts a
         LEFT JOIN ledger_totals lt ON lt.account_id = a.id
ORDER BY a.owner_name;


SELECT
    COALESCE(SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END), 0.00) AS total_credits,
    COALESCE(SUM(CASE WHEN entry_type = 'DEBIT'  THEN amount ELSE 0 END), 0.00) AS total_debits,
    COALESCE(SUM(
                     CASE
                         WHEN entry_type = 'CREDIT' THEN amount
                         WHEN entry_type = 'DEBIT'  THEN -amount
                         ELSE 0
                         END
             ), 0.00) AS net_difference
FROM ledger_entries;