# System Architecture
## Fleet Telematics – Bus Kota

**Author: Surya**

---

## 1. Deskripsi Sistem

Sistem Fleet Telematics Bus Kota merupakan sistem pemantauan armada bus secara real-time. Sistem menerima data telemetri dari simulator bus, memproses data melalui pipeline streaming, menyimpan data pada database, dan menyajikan informasi melalui dashboard.

Sistem menggunakan 20 bus yang terbagi ke dalam empat koridor.

## 2. Diagram Arsitektur Sistem

```mermaid
flowchart TB
    subgraph SIM["1. Data Generation"]
        BUS["Simulator Armada Bus<br/>20 Bus · 4 Koridor"]
    end

    subgraph INGEST["2. Data Ingestion"]
        MQTT["MQTT Broker"]
        BRIDGE["MQTT to Kafka Bridge"]
        KAFKA["Apache Kafka<br/>Topic: bus-telemetry"]
    end

    subgraph PROCESS["3. Stream Processing"]
        SPARK["Apache Spark Streaming"]
        VALID["Data Validation<br/>Filtering & Processing"]
    end

    subgraph STORAGE["4. Data Storage"]
        MONGO[("MongoDB<br/>Raw Telemetry<br/>Alerts & Stop Visits")]
        PG[("PostgreSQL<br/>Streaming Database")]
        MYSQL[("MySQL<br/>Routes · Terminals<br/>Schedules")]
    end

    subgraph WAREHOUSE["5. Data Warehouse"]
        ETL["Pandas ETL"]
        DW[("PostgreSQL<br/>Data Warehouse<br/>Star Schema")]
    end

    subgraph PRESENTATION["6. Visualization"]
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

    MYSQL -. "Route & Schedule Reference" .-> SPARK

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

## 3. Penjelasan Komponen

| Lapisan | Komponen | Fungsi |
|---|---|---|
| Data Generation | Bus Simulator | Menghasilkan data telemetri armada bus |
| Data Ingestion | MQTT, Bridge, Kafka | Menerima dan meneruskan data telemetri |
| Stream Processing | Spark Streaming | Memproses data telemetri secara streaming |
| Data Storage | MongoDB, PostgreSQL, MySQL | Menyimpan data mentah, streaming, dan referensi |
| Data Warehouse | Pandas ETL, PostgreSQL | Mengolah data untuk kebutuhan analisis |
| Visualization | Flask Dashboard | Menampilkan informasi armada dan operasional |

## 4. Alur Data Sistem

1. Simulator menghasilkan data posisi dan kondisi bus.
2. Data dikirim melalui MQTT Broker.
3. MQTT-to-Kafka Bridge meneruskan data ke Apache Kafka.
4. Spark Streaming memproses data telemetri.
5. Data hasil pemrosesan disimpan pada MongoDB dan PostgreSQL.
6. Data historis diolah melalui proses ETL menuju Data Warehouse.
7. Flask Dashboard mengambil data untuk menampilkan posisi bus, KPI, riwayat perjalanan, alert, dan performa rute.

## 5. Dashboard

Dashboard Fleet Telematics menyediakan fitur:

- Live Bus Map: visualisasi posisi bus.
- Fleet & Corridor KPI: ringkasan kondisi armada dan koridor.
- Trip History: riwayat perjalanan bus berdasarkan data GPS.
- Alert Monitoring: pemantauan peringatan operasional.
- Route Performance: analisis performa perjalanan bus.
