# Data catalog

Generated from `governance/contracts/` by `make catalog`; do not edit by hand.

| Table | Data product | Owner | Sensitivity | Grain | Description |
|---|---|---|---|---|---|
| `bronze.cdc_events` | trading v1.0.0 | YZXBiz | restricted | One change event. | Every Debezium change event of the trading database as received. Holds cleartext personal data: readable by the pipeline only; purged per account on erasure. |
| `bronze.trades_raw` | market-data v1.0.0 | YZXBiz | internal | One Kafka record or backfilled REST trade. | Every Coinbase trade message exactly as received from Kafka or the REST backfill. Replay source for silver. |
| `gold.fills_execution` | trading v1.0.0 | YZXBiz | confidential | One fill. | Execution quality per fill: joined to its order and the audited bar of its minute. Readers see main, which only moves after the trading audit passes. |
| `gold.ohlcv_1m` | market-data v1.0.0 | YZXBiz | internal | One product-minute. | One-minute OHLCV bars per product. Readers see main, which only moves after the bars pass DQ. |
| `gold.volatility_1h` | market-volatility v1.0.0 | YZXBiz | public | One product in one UTC hour. | Realized volatility (standard deviation of 1-minute log returns, scaled to an hour) and price range. |
| `marts.execution_quality_daily` | analytics v1.0.0 | YZXBiz | internal | One product, side and UTC day. | Execution quality of the trading desk per product, side and day. Aggregated: no account ids. |
| `marts.market_daily` | analytics v1.0.0 | YZXBiz | public | One product on one UTC day. | Daily OHLCV and VWAP per product, rolled up from the audited 1-minute bars. |
| `ops.dq_results` | operations v1.2.0 | YZXBiz | internal | One check in one run. | Every data quality check result, every run. |
| `ops.erasure_log` | trading v1.0.0 | YZXBiz | confidential | One erased account. | Audit trail of right-to-erasure requests. |
| `ops.lineage_events` | operations v1.2.0 | YZXBiz | internal | One OpenLineage run event. | Which job run read and wrote which datasets: lineage reported by the jobs themselves. |
| `ops.slo_status` | operations v1.2.0 | YZXBiz | internal | One SLO at one evaluation. | Every SLO evaluation: SLI, error budget, burn rates and the alert level. |
| `silver.dim_products` | market-data v1.0.0 | YZXBiz | public | One version of one product. | Coinbase product catalogue as a slowly changing dimension (type 2). |
| `silver.trades` | market-data v1.0.0 | YZXBiz | internal | One trade. | Validated, typed, deduplicated trades. |
| `silver.trades_quarantine` | market-data v1.0.0 | YZXBiz | internal | One rejected bronze row. | Bronze rows that failed validation, with the reason. For inspection, never for analysis. |
| `silver.trading_accounts` | trading v1.0.0 | YZXBiz | confidential | One account (deleted accounts stay as tombstones). | Trading accounts, current state, from CDC. Email is a keyed token; names are not kept. |
| `silver.trading_fills` | trading v1.0.0 | YZXBiz | confidential | One fill. | Fills, from CDC. |
| `silver.trading_orders` | trading v1.0.0 | YZXBiz | confidential | One order. | Orders, current state, from CDC. |

## Service levels

| Data product | Property | Value | Element |
|---|---|---|---|
| market-data | latency | 40 m | `ohlcv_1m.minute` |
| market-data | retention | 30 d | `trades_raw` |
| market-volatility | frequency | 30 m | `` |
| market-volatility | errorRate | 0.02  | `` |
| market-volatility | retention | 90 d | `volatility_1h.hour` |
| trading | latency | 40 m | `fills_execution.filled_at` |
| trading | retention | 30 d | `cdc_events` |
| trading | erasure | 4 d | `cdc_events` |
