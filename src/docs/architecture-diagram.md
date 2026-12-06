# System Architecture Diagram
## Fleet Telematics – Bus Kota

**Author: Surya**

```mermaid
flowchart TB
    subgraph SIM["1. DATA GENERATION"]
        BUS["Bus Simulator<br/>20 Buses · 4 Corridors"]
    end

    subgraph INGEST["2. DATA INGESTION"]
        MQTT["MQTT Broker"]
        BRIDGE["MQTT to Kafka Bridge"]
        KAFKA["Apache Kafka<br/>bus-telemetry"]
    end

    subgraph PROCESS["3. STREAM PROCESSING"]
        SPARK["Apache Spark Streaming"]
        VALID["Data Validation<br/>Filtering & Processing"]
    end

    subgraph STORAGE["4. DATA STORAGE"]
        MONGO[("MongoDB<br/>Raw Telemetry<br/>Alerts & Stop Visits")]
        PG[("PostgreSQL<br/>Streaming Database")]
        MYSQL[("MySQL<br/>Routes · Terminals<br/>Schedules")]
    end

    subgraph WAREHOUSE["5. DATA WAREHOUSE"]
        ETL["Pandas ETL"]
        DW[("PostgreSQL<br/>Data Warehouse<br/>Star Schema")]
    end

    subgraph DASHBOARD["6. PRESENTATION LAYER"]
        DASH["Flask Dashboard"]
        MAP["Live Bus Map"]
        KPI["Fleet & Corridor KPI"]
        HISTORY["Trip History"]
        ALERT["Alert Monitoring"]
        PERFORMANCE["Route Performance"]
    end

    BUS --> MQTT
    MQTT --> BRIDGE
    BRIDGE --> KAFKA
    KAFKA --> SPARK
    SPARK --> VALID

    VALID --> MONGO
    VALID --> PG

    MYSQL -.-> SPARK

    MONGO --> ETL
    MYSQL --> ETL
    PG --> ETL
    ETL --> DW

    PG --> DASH
    DW --> DASH

    DASH --> MAP
    DASH --> KPI
    DASH --> HISTORY
    DASH --> ALERT
    DASH --> PERFORMANCE
```
