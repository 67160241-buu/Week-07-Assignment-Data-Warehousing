# Python Data Pipeline Engineering — ETL Lab

Omnichannel Retail Data Warehouse: ETL pipeline (Extract → Transform → Validate → Load)
ที่ Idempotent และรองรับ Incremental Loading เข้าสู่ SQLite Star Schema

## 1. วิธีติดตั้ง

```bash
pip install pandas openpyxl
```

Python 3.10+ (ใช้ `from __future__ import annotations` และ `dataclass`)

## 2. โครงสร้างไฟล์

```
work/
├── pipeline.py                 # source code หลัก (รันได้ตั้งแต่ต้นจนจบ)
├── data/
│   ├── customers.csv           # แปลงจาก sheet customers ใน dataset ต้นฉบับ
│   ├── products.csv
│   ├── orders_batch_1.csv
│   ├── orders_batch_2.csv
│   └── orders_batch_3.csv
├── retail_dw.db                # SQLite output (สร้างใหม่ทุกครั้งที่รัน)
├── quarantine.csv              # รายการที่ไม่ผ่านตรวจสอบ พร้อม reason_code
├── pipeline_run_log.csv        # ประวัติการรันทุกรอบ
└── README.md
```

> หมายเหตุ: ไฟล์ต้นฉบับเป็น `.xlsx` หลาย sheet — สคริปต์แยกแต่ละ sheet เป็น CSV
> ไว้ล่วงหน้าเพื่อจำลอง "ไฟล์ต้นทางแบบ batch" ตามโจทย์ **ไม่มีการแก้ไขค่าใด ๆ**
> ในขั้นตอนนี้ เป็นเพียงการแปลงรูปแบบไฟล์เท่านั้น

## 3. วิธีรัน

```bash
cd work
python pipeline.py
```

สคริปต์จะรันสาธิตให้ครบ 4 รอบตามที่โจทย์กำหนดโดยอัตโนมัติ:

1. โหลด `orders_batch_1`
2. โหลด `orders_batch_1` **ซ้ำ** → ตรวจสอบว่าจำนวนแถวใน `fact_sales` ไม่เพิ่ม (idempotency)
3. โหลด `orders_batch_2` (incremental)
4. โหลด `orders_batch_3` (incremental)

แต่ละรอบพิมพ์ KPI (`rows_read`, `rows_valid`, `rows_rejected`, `rows_duplicated`,
`rows_loaded`, `fact_row_count`, `net_sales_total`) ออกทาง console และบันทึกลง
`pipeline_run_log` ทั้งในตาราง SQLite และไฟล์ CSV

หากต้องการเรียกใช้เอง สามารถ import และเรียก `run_pipeline()` พร้อม
`PipelineConfig` ที่กำหนดเองได้:

```python
from pipeline import PipelineConfig, run_pipeline
cfg = PipelineConfig(input_path=Path("data"), output_db=Path("retail_dw.db"),
                      batches=["orders_batch_2"], error_mode="quarantine")
run_pipeline(cfg)
```

## 4. โครงสร้าง Star Schema

**Grain ของ `fact_sales`** = หนึ่งรายการขายสินค้าที่ผ่านการตรวจสอบ (valid) ต่อหนึ่ง `order_id`

| ตาราง | คีย์ | คอลัมน์หลัก |
| --- | --- | --- |
| `dim_customer` | `customer_key` (PK), `customer_id` (UNIQUE) | customer_name, province, segment |
| `dim_product` | `product_key` (PK), `product_id` (UNIQUE) | product_name, category |
| `dim_date` | `date_key` (PK, รูปแบบ YYYYMMDD) | full_date, day, month, quarter, year |
| `fact_sales` | `order_id` (PK) | date_key, customer_key, product_key (FK ทั้งหมด), quantity, unit_price, discount_pct, gross_amount, net_amount, payment_method, sales_channel, **updated_at**, **source_batch** |

`fact_sales.order_id` เป็น **PRIMARY KEY** โดยตรง (แทนที่จะใช้ surrogate key แยก) เพราะ
grain คือหนึ่งแถวต่อหนึ่ง order_id พอดี — ทำให้ constraint ป้องกันแถวซ้ำได้ในตัว
โดยไม่ต้องสร้าง UNIQUE INDEX เพิ่ม

คอลัมน์ `updated_at` และ `source_batch` ใน `fact_sales` เกินจากคอลัมน์ขั้นต่ำที่โจทย์
กำหนด แต่จำเป็นสำหรับ **watermark-based upsert** (ใช้ตัดสินว่าแถวใหม่ที่เข้ามาใหม่กว่า
แถวเดิมหรือไม่) และเพื่อ traceability ว่าแต่ละแถวมาจาก batch ไหน

ตารางเสริม:
- `quarantine`: order_id, reason_code, source_batch, raw_payload, quarantined_at
- `pipeline_run_log`: run_id, batch, started_at, ended_at, rows_read, rows_valid,
  rows_rejected, rows_duplicated, rows_loaded, status

## 5. Data Quality Rules (สรุปเหตุผลการ Quarantine)

| reason_code | เงื่อนไข |
| --- | --- |
| MISSING_ORDER_ID | order_id ว่าง |
| INVALID_DATETIME | order_datetime แปลงเป็นวันที่ไม่ได้ (`errors="coerce"`) |
| INVALID_UPDATED_AT | updated_at แปลงเป็นวันที่ไม่ได้ |
| MISSING_CUSTOMER_ID | customer_id ว่าง |
| CUSTOMER_NOT_FOUND | customer_id ไม่พบใน dim_customer |
| MISSING_PRODUCT_ID | product_id ว่าง |
| PRODUCT_NOT_FOUND | product_id ไม่พบใน dim_product |
| PRODUCT_INACTIVE | product_id พบแต่ active_flag = N |
| INVALID_QUANTITY | quantity แปลงเป็นตัวเลขไม่ได้ / ไม่ใช่จำนวนเต็ม 1–20 |
| INVALID_UNIT_PRICE | unit_price แปลงเป็นตัวเลขไม่ได้ หรือ ≤ 0 |
| INVALID_DISCOUNT_PCT | discount_pct ไม่อยู่ในช่วง 0–100 |
| INVALID_PAYMENT_METHOD | payment_method ไม่อยู่ใน mapping ที่รู้จัก |
| INVALID_SALES_CHANNEL | sales_channel ไม่อยู่ใน mapping ที่รู้จัก |

**Normalization mapping:**
- `payment_method`: ตัดช่องว่าง + ปรับตัวพิมพ์เล็ก-ใหญ่ → `Cash / Credit Card / Bank Transfer / PromptPay`
- `sales_channel`: `E-Commerce → Online`, ที่เหลือคง `Store / Online / Marketplace`

**Deduplication:** ใช้ `order_id` เป็น key โดยเก็บระเบียนที่ `updated_at` ล่าสุด
คำนวณจากทุกแถว valid ใน batch ปัจจุบัน รวมกับที่โหลดไปแล้วใน `fact_sales` (ผ่าน
watermark) — ถ้า order เดิมกลับมาพร้อม `updated_at` ใหม่กว่า จะ **update** แถวเดิม
(`INSERT ... ON CONFLICT(order_id) DO UPDATE ... WHERE excluded.updated_at > fact_sales.updated_at`)
ถ้า `updated_at` เท่าเดิมหรือเก่ากว่า จะถูกข้าม (ทำให้ idempotent)

**KPI formula:** `rows_read = rows_valid (ก่อน dedupe) + rows_rejected` เสมอ (ดูใน
`pipeline_run_log`) ส่วน `rows_duplicated` และ `rows_loaded` คำนวณ *หลัง* ขั้นตอน
dedupe แยกต่างหาก เพราะ duplicate ไม่ใช่ข้อผิดพลาดของข้อมูล (ไม่ถูก reject) แต่เป็น
เวอร์ชันเก่าของ order เดียวกันที่ไม่ต้องโหลดซ้ำ

> หมายเหตุ: เนื่องจากโจทย์ให้รัน `batch_1` ซ้ำเพื่อสาธิต idempotency ตาราง
> `quarantine` จึงมีแถวจาก `batch_1` ถูกบันทึกซ้ำสองครั้ง (คนละรอบการรัน คนละ
> `quarantined_at`) ซึ่งตั้งใจให้เป็นแบบนั้น — ตาราง quarantine เก็บ audit trail
> ของทุกความพยายามโหลด ไม่ได้ dedupe เหมือน fact_sales เพราะแถวที่ reject ไม่มี
> primary key ทางธุรกิจที่ใช้ตัดสินความซ้ำได้อย่างปลอดภัย (เช่น order_id ว่างก็มีได้)

## 6. ผลการรัน (ตัวอย่างจริงจากการรันล่าสุด)

| Round | batch | rows_read | valid | rejected | duplicated | loaded | fact_row_count |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | orders_batch_1 | 420 | 373 | 47 | 0 | 373 | 373 |
| 2 | orders_batch_1 (ซ้ำ) | 420 | 373 | 47 | 0 | **0** | 373 (ไม่เพิ่ม ✅) |
| 3 | orders_batch_2 | 424 | 366 | 58 | 1 | 365 | 737 |
| 4 | orders_batch_3 | 424 | 370 | 54 | 3 | 366 | 1,103 |

ยอดขายสุทธิรวมสุดท้าย (`SUM(net_amount)`): **2,697,350.29**

## 7. Reflection — เหตุใด Availability จึงสำคัญกว่า Strictness ใน Production Pipeline

ใน production pipeline ข้อมูลต้นทางมักไม่สมบูรณ์แบบเสมอ ถ้า pipeline หยุดทั้งระบบ
ทันทีที่เจอแถวผิดพลาดเพียงแถวเดียว (strict mode) ผลกระทบจะลามไปถึงข้อมูลที่ถูกต้อง
อีกหลายพันแถวที่รอโหลดอยู่ในไฟล์เดียวกัน ทำให้ธุรกิจไม่มีข้อมูลใหม่ไปใช้งานเลย
ทั้งที่ปัญหาจริงอาจกระทบแค่ 1% ของข้อมูล การออกแบบให้แยกแถวเสียไปไว้ที่
quarantine พร้อม reason_code (แบบที่ทำใน Task 2) ทำให้ pipeline ยังคง
**Available** — ข้อมูลส่วนใหญ่ที่ valid ยังไหลเข้าคลังข้อมูลได้ตามเวลา ในขณะที่
ทีมข้อมูลสามารถไปตรวจสอบและแก้ไขเฉพาะส่วนที่ผิดปกติได้ทีหลังโดยไม่ปิดกั้นงานอื่น

นอกจากนี้ Strictness ที่มากเกินไปมักนำไปสู่ "false positive failure" คือ pipeline
ล้มเพราะ edge case เล็กน้อยที่ไม่ได้กระทบความถูกต้องของธุรกิจจริง ๆ (เช่น
สะกดคำผิดเล็กน้อยใน payment_method) ซึ่งสร้างภาระ on-call และลดความเชื่อมั่นใน
ระบบ ในทางกลับกัน ความเสียหายจากการปล่อยข้อมูลเสียบางแถวเข้าไปทั้งที่ไม่ได้
ตรวจสอบเข้มงวด (สูญเสีย Strictness) มักแก้ไขย้อนหลังได้ง่ายกว่า — เพียงแก้ที่
quarantine แล้ว replay batch นั้นใหม่ เพราะ pipeline ถูกออกแบบให้ **Idempotent**
อยู่แล้ว (Task 4) การไม่ downtime ทั้งระบบจึงคุ้มค่ากว่าการ block ทุกอย่างเพื่อ
ความสมบูรณ์แบบ 100%

สุดท้าย ธุรกิจ Omnichannel Retail ต้องการเห็นยอดขายรายวันแบบต่อเนื่องเพื่อการ
ตัดสินใจ — ความล่าช้าของข้อมูล (จาก pipeline ที่หยุดบ่อย) สร้างความเสียหายเชิงธุรกิจ
ที่ชัดเจนกว่าความผิดพลาดเล็กน้อยในข้อมูลบาง record ที่ถูกกักไว้ใน quarantine และ
ยังตรวจสอบย้อนหลังได้เสมอ
