# ELT + CDC base

Pipeline tối thiểu nhưng đúng: Postgres → CDC log-based → landing → warehouse.

```
Postgres (wal_level=logical)
    │  replication slot + wal2json
    ▼
src/snapshot.py  ── base load ──┐
src/extract.py   ── stream   ───┤
                                ▼
                    landing/*.jsonl   (append-only, bất biến)
                                │
                        src/load.py
                                ▼
                    raw.cdc_events    (append-only, JSON)
                                │
                     src/transform.py
                    ┌───────────┴───────────┐
                    ▼                       ▼
            stg.<table>              history.<table>
        (1 dòng/PK, tombstone)      (SCD2, valid_from/to)
                    │
            stg.<table>_current  ← BI dùng cái này
```

## Chạy

```bash
pip install -r requirements.txt

# A. Không cần Postgres — test tầng warehouse bằng dữ liệu giả
make demo

# B. Đầy đủ
make up            # dựng Postgres nguồn
make snapshot      # tạo slot TRƯỚC, rồi base load
make extract       # terminal riêng, để nó chạy
psql postgres://cdc:cdc@localhost:5433/appdb -f scripts/simulate_changes.sql
make elt           # load + transform
```

Kiểm chứng:

```sql
SELECT * FROM stg.customers_current;         -- id=3 đã biến mất
SELECT * FROM stg.customers WHERE is_deleted; -- tombstone vẫn còn
SELECT * FROM history.customers ORDER BY id, valid_from;
```

## Ba quyết định thiết kế cốt lõi

**1. `lsn` là watermark kiêm tie-breaker.** Snapshot ghi `lsn = 0`, event thật ghi
LSN thật từ WAL. Dedup lấy `max(lsn)` theo PK, nên snapshot và stream chồng lấn
nhau bao nhiêu cũng không sai. Đó là lý do không cần khoá bảng nguồn khi bootstrap.

**2. Chỉ confirm LSN sau khi fsync.** `extract.py` gọi `send_feedback()` sau khi
file landing đã nằm trên đĩa. Confirm sớm một nhịp = Postgres xoá WAL = mất dữ
liệu vĩnh viễn nếu process chết. Đổi lại ta chấp nhận **at-least-once**: crash
rồi replay sẽ tạo event trùng.

**3. Vì at-least-once nên mọi thứ phía sau phải idempotent.** Tầng transform
rebuild từ raw và dedup theo `(pk_hash, lsn)`. Đã test: nạp trùng toàn bộ
landing khiến `raw.cdc_events` tăng gấp đôi, nhưng `stg` và `history` không đổi
một dòng nào.

## DELETE

`REPLICA IDENTITY FULL` (xem `sql/seed.sql`) khiến WAL mang theo toàn bộ giá trị
cũ khi UPDATE/DELETE. Không có nó, event delete chỉ có primary key và bản ghi
SCD2 cuối cùng sẽ rỗng hết các cột. Cái giá là WAL to hơn.

Ở đích, delete không xoá thật mà thành **tombstone** `is_deleted = true` — giữ
lịch sử, và `stg.<table>_current` lọc nó ra giúp.

## Schema drift

Nguồn thêm cột → cột đó vẫn vào `raw.cdc_events` nguyên vẹn (JSON, không schema).
Khai thêm vào `models.yml` rồi `make transform` là nó nổi lên staging, **kể cả
dữ liệu quá khứ**. Đây chính là lý do ELT giữ raw thay vì transform ngay từ đầu.

## Cạm bẫy vận hành

| Vấn đề | Triệu chứng | Xử lý |
|---|---|---|
| Slot bị bỏ đói | Ổ đĩa DB nguồn đầy dần | `make slot-status`, alert khi `retained` > ngưỡng; drop slot nếu bỏ hẳn consumer |
| Consumer chết quá lâu | WAL đã bị xoá, không resume được | Drop slot → tạo lại → snapshot lại từ đầu |
| Bảng không có PK | `snapshot.py` báo lỗi ngay | Thêm PK, hoặc dùng unique key thay thế |
| `wal_level` không phải `logical` | Không tạo được slot | Sửa config rồi **restart** Postgres (không reload được) |
| DDL trên bảng nguồn | wal2json không phát DDL | Phải quản lý migration ở tầng `models.yml` |

## Đổi warehouse

Chỉ 2 chỗ phụ thuộc DuckDB:

- `src/load.py` — đổi `read_json` sang `COPY` (Snowflake) / `LOAD DATA` (BigQuery)
  / `INSERT INTO ... FROM s3()` (ClickHouse).
- `src/transform.py` — SQL gần chuẩn ANSI; `QUALIFY` có ở Snowflake/BigQuery/
  Databricks, nếu engine không hỗ trợ thì đổi thành subquery `WHERE rn = 1`.

Landing zone và envelope event giữ nguyên. Muốn thay bằng Debezium + Kafka thì
envelope trong `src/events.py` đã bám sát format Debezium (`op`, `before`,
`after`) nên phần transform dùng lại được gần như nguyên vẹn.