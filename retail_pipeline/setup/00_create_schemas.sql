-- Run once (SQL editor or notebook) before the first pipeline run.
CREATE SCHEMA IF NOT EXISTS de_prod.dbx_bronze_prod;
CREATE SCHEMA IF NOT EXISTS de_prod.dbx_silver_prod;
CREATE SCHEMA IF NOT EXISTS de_prod.dbx_gold_prod;

-- Handy checks after a run ------------------------------------------------

-- Events received per regional feed and operation
-- SELECT region, operation, count(*) FROM de_prod.dbx_bronze_prod.transactions GROUP BY ALL ORDER BY ALL;

-- CDC in action: one corrected sale, every version (SCD2) vs current (SCD1)
-- SELECT transaction_id FROM de_prod.dbx_bronze_prod.transactions WHERE operation = 'UPDATE' LIMIT 1;
-- SELECT * FROM de_prod.dbx_silver_prod.transactions_history WHERE transaction_id = '<id>' ORDER BY __START_AT;
-- SELECT * FROM de_prod.dbx_silver_prod.transactions         WHERE transaction_id = '<id>';

-- Voided sales: in history (closed), gone from current state
-- SELECT h.transaction_id, h.__END_AT
-- FROM de_prod.dbx_silver_prod.transactions_history h
-- LEFT ANTI JOIN de_prod.dbx_silver_prod.transactions t USING (transaction_id)
-- WHERE h.__END_AT IS NOT NULL;

-- Rows rejected by data-quality rules
-- SELECT failed_rules, count(*) FROM de_prod.dbx_silver_prod.transactions_quarantine GROUP BY ALL;

-- Sales by region
-- SELECT * FROM de_prod.dbx_gold_prod.daily_region_sales ORDER BY billing_date DESC, revenue DESC;
