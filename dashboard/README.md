# `dashboard/` — Real-Time Streamlit Fraud Dashboard

Displays live fraud alerts (`< 5 s` latency from Kafka ingestion), client risk profiles from HBase (`alertes`, `profils`), stream throughput, and model metrics.

## Commands

```bash
# Run Streamlit dashboard locally
streamlit run dashboard/app.py --server.port 8501
```
