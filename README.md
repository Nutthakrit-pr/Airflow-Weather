# Weather Pipeline - ระบบประมวลผลข้อมูลสภาพอากาศ

## 📋 บทบัญญัติ

ระบบนี้เป็น **ETL Pipeline** (Extract, Transform, Load) สำหรับดึงและประมวลผลข้อมูลสภาพอากาศในบริเวณกรุงเทพฯ โดยใช้ **Apache Airflow** ในรูปแบบ containerized

---

## 🎯 วัตถุประสงค์

- **ดึงข้อมูล** (Extract): เก็บข้อมูลอุณหภูมิและความเร็วลมจาก Open-Meteo API ย้อนหลัง 30 วัน
- **ตรวจสอบคุณภาพ** (Transform): ตรวจสอบข้อมูลเสียและแยกออก
- **สร้างฟีเจอร์** (Process): จำแนกอุณหภูมิเป็นหมวดหมู่
- **เปลี่ยนรูปแบบ** (Convert): แปลงจาก CSV เป็น Parquet
- **บันทึกลงฐานข้อมูล** (Load): บันทึกเฉพาะลมแรง (> 10 m/s) ลงใน PostgreSQL

---

## 🏗️ สถาปัตยกรรมระบบ

### องค์ประกอบหลัก

```
┌─────────────────────────────────────────────────────────────┐
│                    Weather Pipeline                         │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. EXTRACT (extract_task)                                │
│     └─> Open-Meteo API (Bangkok: 13.75°N, 100.51°E)      │
│         • อุณหภูมิ (Temperature)                           │
│         • ความเร็วลม (Wind Speed)                         │
│                                                             │
│  2. TRANSFORM (transform_task)                            │
│     └─> raw_weather.csv                                   │
│         └─> ตรวจสอบข้อมูลเสีย                             │
│             • ค่าว่าง (NULL)                               │
│             • อุณหภูมิ > 60°C                              │
│         └─> แยกเก็บในโฟลเดอร์ Invalid/                    │
│         └─> clean_step1.csv (ข้อมูลปกติ)                  │
│                                                             │
│  3. PROCESS (process_task)                                │
│     └─> clean_step2.csv                                   │
│         └─> เพิ่มหมวดหมู่อุณหภูมิ                          │
│             • Very Hot: ≥ 35°C                            │
│             • Hot: 30-34°C                                │
│             • Normal: < 30°C                              │
│                                                             │
│  4. CONVERT (convert_task)                                │
│     └─> processed_weather.parquet                         │
│         (เปลี่ยนรูปแบบ CSV → Parquet สำหรับประสิทธิภาพ)    │
│                                                             │
│  5. LOAD (load_task)                                      │
│     └─> PostgreSQL (daily_weather table)                  │
│         └─> กรองเฉพาะลมแรง: wind_speed > 10 m/s          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 📁 โครงสร้างโปรเจกต์

```
weather_pipeline/
├── README.md                 # ไฟล์นี้
├── dockerfile               # สร้าง Image สำหรับ Airflow
├── docker-compose.yaml      # ระบบ orchestration
├── dags/
│   └── weather_etl.py       # DAG หลักของ Pipeline
├── data/
│   ├── raw_weather.csv      # ข้อมูลดิบจาก API
│   ├── clean_step1.csv      # ข้อมูลหลังตรวจสอบคุณภาพ
│   ├── clean_step2.csv      # ข้อมูลหลังสร้างฟีเจอร์
│   └── processed_weather.parquet # ข้อมูลในรูปแบบ Parquet
└── Invalid/
    └── invalid_records_YYYYMMDD.csv # ข้อมูลเสีย (ตามวันที่)
```

---

## 🚀 วิธีการใช้งาน

### ข้อกำหนดเบื้องต้น

- **Docker** >= 20.10
- **Docker Compose** >= 1.29

### ขั้นตอนการเริ่มต้น

#### 1. เปิด Services

```bash
docker-compose up -d
```

คำสั่งนี้จะสร้างและเริ่มต้อง:
- **PostgreSQL**: ฐานข้อมูล (พอร์ต 5432)
- **Adminer**: UI สำหรับบริหารฐานข้อมูล (พอร์ต 8081)
- **Airflow WebServer**: อินเตอร์เฟส DAG (พอร์ต 8080)

#### 2. เข้าใช้งาน Airflow

- URL: `http://localhost:8080`
- Username: `admin`
- Password: `admin`

#### 3. เปิดใช้งาน DAG

1. ไปที่ DAGs tab
2. ค้นหา `final_weather_pipeline`
3. คลิกสวิตช์เพื่อเปิดใช้งาน
4. DAG จะทำงานตามตารางเวลา (ทุกวันเวลา 00:00 UTC)

#### 4. ตรวจสอบข้อมูลผ่าน Adminer

- URL: `http://localhost:8081`
- ข้อมูลการเข้าสู่ระบบ:
  - Server: `postgres:5432`
  - User: `airflow`
  - Password: `airflow`
  - Database: `weather_db`
  - Table: `daily_weather`

### ปิด Services

```bash
docker-compose down
```

---

## 📊 ขั้นตอนการประมวลผล (Step-by-Step)

### Step 1: Extract (ดึงข้อมูล)
```python
extract_weather()
# ✓ ดึงข้อมูล 30 วันย้อนหลัง
# ✓ ตัวแปร: อุณหภูมิ (hourly) + ความเร็วลม (hourly)
```

### Step 2: Transform (ตรวจสอบคุณภาพ)
```python
transform_task()
# ✓ บันทึก raw_weather.csv
# ✓ ระบุข้อมูลเสีย:
#   - อุณหภูมิเป็น NULL
#   - อุณหภูมิ > 60°C (ผิดปกติ)
# ✓ แยกเก็บลงโฟลเดอร์ Invalid/
# ✓ บันทึก clean_step1.csv (ข้อมูลปกติ)
```

### Step 3: Process (สร้างฟีเจอร์)
```python
process_task()
# ✓ อ่าน clean_step1.csv
# ✓ เพิ่มคอลัมน์: temp_category
#   - Very Hot (อุณหภูมิ ≥ 35°C)
#   - Hot (อุณหภูมิ 30-34°C)
#   - Normal (อุณหภูมิ < 30°C)
# ✓ บันทึก clean_step2.csv
```

### Step 4: Convert (เปลี่ยนรูปแบบ)
```python
convert_task()
# ✓ อ่าน clean_step2.csv
# ✓ บันทึกเป็น Parquet (ประหยัดหน่วยเก็บฯ ~80%)
```

### Step 5: Load (บันทึกฐานข้อมูล)
```python
load_task()
# ✓ อ่าน processed_weather.parquet
# ✓ กรองเฉพาะ wind_speed > 10 m/s
# ✓ บันทึกเข้า PostgreSQL (table: daily_weather)
```

---

## 📝 สคีมาฐานข้อมูล

### ตาราง: `daily_weather`

| คอลัมน์ | ชนิดข้อมูล | คำอธิบาย |
|--------|----------|---------|
| `record_time` | `DATETIME` | เวลาที่บันทึก |
| `temp_celsius` | `FLOAT` | อุณหภูมิ (°C) |
| `wind_speed` | `FLOAT` | ความเร็วลม (m/s) - เฉพาะ > 10 |
| `temp_category` | `VARCHAR` | หมวดหมู่อุณหภูมิ |

---

## 🛠️ Docker Services

### 1. **PostgreSQL (postgres:13)**
- ฐานข้อมูลหลัก
- พอร์ต: `5432`
- เข้าใจได้: `airflow:airflow`
- ฐานข้อมูล: `weather_db`
- Volume: `postgres_data` (ข้อมูลคงอยู่เมื่อ restart)

### 2. **Adminer**
- UI สำหรับบริหารฐานข้อมูล
- พอร์ต: `8081`
- รองรับฐานข้อมูลหลายประเภท

### 3. **Airflow WebServer (apache/airflow:2.7.2)**
- Executor: `LocalExecutor`
- พอร์ต: `8080`
- Volumes:
  - `./dags:/opt/airflow/dags` (DAG scripts)
  - `./data:/opt/airflow/data` (ไฟล์ข้อมูล)

---

## 🔧 ติดตั้ง Dependencies

### Dockerfile
```dockerfile
FROM apache/airflow:2.7.2
RUN pip install pandas pyarrow sqlalchemy psycopg2-binary requests
```

**Packages:**
- `pandas`: ประมวลผลข้อมูล
- `pyarrow`: ไฟล์ Parquet
- `sqlalchemy`: ORM สำหรับ Database
- `psycopg2-binary`: Driver PostgreSQL
- `requests`: HTTP client สำหรับ API

---

## 📈 ตัวอย่างผลลัพธ์

### `raw_weather.csv`
```
record_time,temp_celsius,wind_speed
2024-04-15 00:00,28.5,5.2
2024-04-15 01:00,27.8,4.1
2024-04-15 02:00,27.2,3.8
```

### `clean_step2.csv`
```
record_time,temp_celsius,wind_speed,temp_category
2024-04-15 00:00,28.5,5.2,Normal
2024-04-15 01:00,27.8,4.1,Normal
2024-04-15 02:00,27.2,3.8,Normal
```

### ฐานข้อมูล (PostgreSQL)
```
record_time         | temp_celsius | wind_speed | temp_category
2024-04-15 09:00    | 35.2         | 12.5       | Very Hot
2024-04-15 10:00    | 36.1         | 11.8       | Very Hot
```

---

## 🐛 การแก้ไขปัญหา

### ปัญหา: DAG ไม่แสดงใน Airflow UI

**วิธีแก้:**
```bash
# ตรวจสอบลอก
docker-compose logs airflow-webserver

# รีสตาร์ท Airflow
docker-compose restart airflow-webserver
```

### ปัญหา: ไม่สามารถเชื่อมต่อ PostgreSQL

**วิธีแก้:**
```bash
# ตรวจสอบ PostgreSQL กำลังทำงาน
docker-compose ps

# ดูลอก PostgreSQL
docker-compose logs postgres

# รีสตาร์ททั้งหมด
docker-compose down && docker-compose up -d
```

### ปัญหา: DAG มีข้อผิดพลาด

**วิธีแก้:**
1. ตรวจสอบไฟล์ `dags/weather_etl.py` เพื่อหาข้อผิดพลาด
2. ดูลอก DAG ใน UI
3. ปิด DAG แล้วเปิดใหม่

---

## 📚 อ้างอิงเพิ่มเติม

- [Open-Meteo API Documentation](https://open-meteo.com/en/docs)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)
- [Docker Documentation](https://docs.docker.com/)

---

## 📄 ลิขสิทธิ์

โปรเจกต์นี้เป็นการสาธารณะ สามารถใช้งานและแก้ไขได้อย่างอิสระ

---

**ปรับปรุงครั้งสุดท้าย:** พฤษภาคม 2026
