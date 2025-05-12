                 +-------------------+
                 |  Telecom Network  |
                 | (CDRs, Usage Logs)|
                 +--------+----------+
                          |
                          v
       +------------------------+
       | Kafka / PubSub / Kinesis|
       +-----------+------------+
                   |
                   v
           +---------------+
           | Databricks    |
           |  Auto Loader  |
           +---------------+
                   |
                   v
       +------------------------+
       | Bronze Layer (Raw Data)|
       | Delta Lake            |
       +------------------------+
                   |
        (Stream Processing via Structured Streaming)
                   |
                   v
     +---------------------------------+
     | Silver Layer (Cleaned & Parsed) |
     | Aggregates per user, tower, app |
     +---------------------------------+
                   |
        (Batch Processing + Feature Eng.)
                   |
                   v
     +--------------------------------+
     | Gold Layer (BI & ML Features) |
     | Predict churn, recommend plans |
     +--------------------------------+
                   |
                   v
   +----------------------+   +------------------------+
   | BI Dashboards (PowerBI)| | ML Models (AutoML/MLflow) |
   +----------------------+   +------------------------+

