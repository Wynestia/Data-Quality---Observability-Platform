# PostgreSQL CDC Pipeline — แผนการสร้าง

> เป้าหมาย: ส่งการเปลี่ยนแปลงจากฐานข้อมูลต้นทางไปปลายทางแบบ incremental และ**พิสูจน์ว่าข้อมูลไม่หายและไม่ซ้ำ แม้ pipeline ล่ม**
> ขอบเขต: **Minimal MVP** | รันแบบ **Local + Docker** | เน้น **Database + Data Engineering**

---

## 1. ภาพรวม

CDC (Change Data Capture) คือการจับเฉพาะข้อมูลที่เปลี่ยน แล้วส่งต่อไปปลายทาง

```
โอนเงินจำลอง → PostgreSQL (source) ── trigger เขียนลงตาราง changes

Airflow DAG (ทุก 1 นาที)
  apply_changes → dbt run → dbt test → reconcile
  (source → target)  (data mart)              └─ task ใดล้มเหลว → Slack
```

ต่างจาก Online Retail Data Pipeline ที่มีอยู่แล้ว:

| | Retail Pipeline | โปรเจกต์นี้ |
|---|---|---|
| การโหลด | โหลดรายการขาย | CDC: เฉพาะแถวที่เปลี่ยน |
| คำถามหลัก | ข้อมูลขาเข้าสะอาดไหม | ปลายทางตรงกับต้นทางไหม แม้ pipeline ล่ม |
| การทดสอบ | ตรวจคุณภาพข้อมูล (GX) | จงใจทำให้ล่มแล้วตรวจความถูกต้อง |

---

## 2. Stack

| ชั้นงาน | เครื่องมือ | หน้าที่ |
|---|---|---|
| Source + Target | **PostgreSQL** | แยกเป็น 2 database |
| Capture | trigger + ตาราง `changes` | เขียนใน transaction เดียวกับข้อมูลจริง |
| Orchestration | **Airflow** | schedule, retry, run history |
| Load | **Python** (`psycopg2`) ใน Airflow task | ย้ายการเปลี่ยนแปลงไปปลายทาง |
| Transform + Test | **dbt Core** | incremental model และ test ที่ปลายทาง |
| Alerting | Slack Incoming Webhook | แจ้งเมื่อ task ล้มเหลว |
| Packaging | **Docker Compose** | PostgreSQL + Airflow |

**ข้อแลกเปลี่ยน**
- trigger-based CDC เพิ่มภาระการเขียนให้ต้นทาง ระบบ production มักใช้ log-based CDC (เช่น Debezium อ่าน WAL)
- Airflow ทำงานเป็นรอบ จึงเป็น **micro-batch** ไม่ใช่ real-time ข้อมูลช้าได้อย่างน้อยเท่ารอบ schedule

---

## 3. หลักการออกแบบ

| ปัญหา | วิธีแก้ |
|---|---|
| task ล่มกลางทาง | apply ทั้ง batch ใน transaction เดียว แล้วค่อยลบจาก `changes` |
| ล่มหลัง apply แต่ก่อนลบ ทำให้ retry ส่งซ้ำ | ปลายทางใช้ upsert ตาม primary key ส่งซ้ำแล้วผลเท่าเดิม |
| ปลายทางเห็น transaction แค่ครึ่งเดียว | อ่าน `changes` ที่ commit แล้วทั้งหมดในคำสั่งเดียว ไม่ตัด batch กลาง transaction |
| เลข `id` ของ `changes` ไม่เรียงตามลำดับ commit | ลบตาม `id` ที่ apply แล้วจริง ไม่จำแค่ "id ล่าสุด" |
| DAG run ซ้อนกัน | ตั้ง `max_active_runs=1` |
| เทียบต้นทางกับปลายทางตอนยังมีการเขียน | เทียบทีละแถวตอนหยุดเขียน ระหว่างรันตรวจยอดเงินรวมด้วย dbt test |

**ข้อจำกัดของ MVP:** รองรับแค่ INSERT และ UPDATE, ถ้างานค้างเยอะ batch จะใหญ่

---

## 4. โครงสร้างโปรเจกต์

```
├── Workload/             # schema ต้นทางและปลายทาง, โอนเงินจำลอง, failure test
├── Pipeline/
│   ├── dags/             # Airflow DAG + โค้ด apply และ reconcile
│   └── dbt/              # models + tests
├── docker-compose.yml
├── README.md             # วิธีรันและผลที่วัดได้
└── PLAN.md
```

---

## 5. เฟสการทำงาน

| เฟส | งาน | ถือว่าเสร็จเมื่อ |
|---|---|---|
| 1. Setup | Docker Compose, schema, trigger | แก้ข้อมูลต้นทางแล้วมีแถวใน `changes` |
| 2. Airflow | DAG อ่าน, upsert, ลบ | ข้อมูลปลายทางตรงกับต้นทาง |
| 3. dbt | incremental model สรุปยอดโอนรายบัญชี + test | `dbt test` ผ่าน |
| 4. Reconcile + Alert | เทียบทีละแถว, แจ้ง Slack | แก้ปลายทางให้ผิดแล้วมีแจ้งเตือน |
| 5. Failure test | โอนเงินพร้อมกันหลาย connection และสุ่มทำให้ task ล่ม | ไม่มีแถวหายหรือซ้ำ และยอดเงินรวมปลายทางคงที่ |
| 6. วัดผล + README | บันทึกจำนวนแถว, จำนวนครั้งที่ล่ม, p95 lag | ตัวเลขอยู่ใน README และรันซ้ำได้ |

**ทำทีหลังถ้ามีเวลา:** เปลี่ยน schema ระหว่างระบบรัน, รองรับ DELETE, เปลี่ยนเป็น log-based CDC

---

## 6. Resume

ใส่ได้เมื่อเฟส 1–6 ผ่านแล้ว และใช้ตัวเลขจากผลรันจริงเท่านั้น

**PostgreSQL CDC Pipeline** — *Data Engineering, Change Data Capture, Reliability*
- Built an Airflow-orchestrated CDC pipeline that incrementally replicates PostgreSQL changes using trigger-based capture
- Designed idempotent, atomic batch loads that recover from task failures without losing or duplicating records
- Built dbt incremental models and tests, with source-to-target reconciliation and Slack failure alerts
- Verified row-level consistency across **N** injected failures on **X** transactions, with p95 lag of **Y** seconds
