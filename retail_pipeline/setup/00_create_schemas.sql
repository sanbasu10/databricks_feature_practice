-- Run once (SQL editor or notebook) before the first pipeline run.
CREATE SCHEMA IF NOT EXISTS de_prod.dbx_bronze_prod;
CREATE SCHEMA IF NOT EXISTS de_prod.dbx_silver_prod;
CREATE SCHEMA IF NOT EXISTS de_prod.dbx_gold_prod;

-- Handy checks after a run:
-- SELECT failed_rules, count(*) FROM de_prod.dbx_silver_prod.transactions_quarantine GROUP BY ALL;
-- SELECT * FROM de_prod.dbx_silver_prod.customers WHERE customer_id = 'Cust_42' ORDER BY __START_AT;
-- SELECT * FROM de_prod.dbx_gold_prod.daily_store_sales ORDER BY billing_date DESC, revenue DESC;
