"""
# Pipeline doanh thu theo ngày: idempotent, data_interval, backfill

Mục đích: dựng pipeline Postgres tính doanh thu đúng MỘT ngày theo `data_interval`,
ghi idempotent (DELETE ngày đó rồi INSERT), rồi chạy lại và backfill để chứng minh
chạy bao nhiêu lần dữ liệu cũng không sai.

```
orders_raw (mỗi đơn 1 dòng)  --DAG-->  daily_sales (mỗi ngày 1 dòng: số đơn, tổng tiền)
```

Chuẩn bị (một lần):
- Database `sales_dw` trong container postgres, bảng `orders_raw` (360 đơn mẫu,
  20/11 -> 04/12, mỗi giờ 1 đơn => mỗi ngày 24 đơn / 3000) và bảng `daily_sales`.
  `docker compose exec postgres psql -U airflow -d airflow -c "CREATE DATABASE sales_dw;"`
  rồi `docker compose exec postgres psql -U airflow -d sales_dw` và dán từng câu
  (không dùng `\\c` khi dán nhiều dòng, psql sẽ nuốt các dòng sau làm tham số):

```sql
CREATE TABLE orders_raw (order_id serial PRIMARY KEY, order_ts timestamptz NOT NULL, amount numeric(10,2) NOT NULL);
INSERT INTO orders_raw (order_ts, amount) SELECT ts, 10 * (1 + extract(hour FROM ts AT TIME ZONE 'UTC')) FROM generate_series('2026-11-20 00:00+00'::timestamptz, '2026-12-04 23:00+00'::timestamptz, interval '1 hour') AS ts;
CREATE TABLE daily_sales (sale_date date NOT NULL, total_orders int NOT NULL, total_amount numeric(12,2) NOT NULL, loaded_at timestamptz DEFAULT now());
CREATE TABLE daily_sales_bad (LIKE daily_sales INCLUDING DEFAULTS);
```
- Connection `sales_dw` (Admin -> Connections): type Postgres, host `postgres`,
  database `sales_dw`, login/password `airflow`, port 5432.

Kiểm tra dữ liệu:
`docker compose exec postgres psql -U airflow -d sales_dw -c "SELECT * FROM daily_sales ORDER BY sale_date;"`

Câu hỏi 1: Unpause DAG lúc 05/12 01:07 giờ VN (= 04/12 18:07 UTC), catchup=False.
Run đầu tiên xử lý ngày nào? Vì sao `run_id` là `scheduled__2026-12-04...` mà SQL lại ghi ngày 03/12?

Kết luận:
- Run xử lý ngày 03/12: khoảng 03/12 00:00 -> 04/12 00:00 UTC. DAG tính theo UTC, lúc bật UTC
  vẫn là 04/12 (chưa hết ngày) nên ngày gần nhất đã kết thúc là 03/12. Nhìn giờ VN (05/12) dễ đoán sai.
- `run_id` lấy theo `run_after` (= data_interval_end = 04/12); `logical_date` = data_interval_start = 03/12.
  Muốn biết run xử lý ngày nào thì xem logical_date / data interval, không nhìn run_id.
- Lần thử 1 lỗi `relation "daily_sales" does not exist` vì chưa tạo bảng. Tạo bảng rồi Clear
  là chạy lại đúng run cũ, không cần trigger run mới.
- Kết quả `2026-12-03 | 24 | 3000.00`, khớp với đếm tay trực tiếp từ `orders_raw`.

Câu hỏi 2: Clear cùng một ngày nhiều lần (và trigger tay thêm). `daily_sales` có bao nhiêu dòng?
Log `Rows affected` báo gì?

Kết luận:
- Ngày 03/12 được ghi thành công 5 lần (1 run scheduled + run manual Clear 3 lần) mà vẫn chỉ 1 dòng
  24 / 3000. `loaded_at` đổi sau mỗi lần => dòng cũ bị xóa, dòng mới được ghi.
- Trigger tay cũng nhận interval 03/12 -> 04/12 (timetable tự suy ra ngày đã xong gần nhất),
  nên 2 run khác nhau cùng xử lý 1 ngày vẫn không nhân đôi.
- `Rows affected` = số dòng câu đầu tiên (DELETE) xóa được: lần đầu 0, các lần sau 1.
  Đừng tin log 100%, kiểm tra trực tiếp dữ liệu.
- DELETE và INSERT chạy chung 1 transaction: INSERT lỗi thì DELETE bị rollback, ngày đó không
  bao giờ mất trắng. Tách thành 2 task là mất tính chất này.

Câu hỏi 3: `airflow backfill create` 7 ngày 20/11 -> 26/11 với `--max-active-runs 2`.
DAG có catchup=False thì backfill có chạy không? Bao nhiêu run chạy cùng lúc? Ai chạy các run đó?

`docker compose exec airflow-scheduler airflow backfill create --dag-id idempotent_daily_sales --from-date 2026-11-20 --to-date 2026-11-26 --max-active-runs 2`
(thêm `--dry-run` để chỉ xem danh sách ngày)

Kết luận:
- Có. catchup chỉ quyết định scheduler có TỰ chạy bù khi bật DAG hay không; backfill là lệnh riêng.
- Tạo 7 run `run_type = backfill` (`backfill__...`), chạy theo từng cặp: lúc đầu `queued:5 running:2`.
  Cả đợt xong trong ~10 giây, mỗi ngày `24 | 3000.00`.
- Airflow 3: lệnh chỉ TẠO dag_run, scheduler chạy chúng như run thường (hiện trên UI, theo pool/queue).
  Airflow 2 dùng tiến trình BackfillJob riêng; project cũ (sales-analytics-platform) né nó vì
  deadlock với dynamically mapped tasks và tự backfill bằng `dags trigger --conf`.
- `--max-active-runs` của backfill độc lập với `max_active_runs` của DAG. Scheduler không ưu tiên
  run thường hơn run backfill, nên để thấp để backfill không chiếm hết slot.

Tóm lại:
- Mỗi run chỉ đọc dữ liệu trong `[data_interval_start, data_interval_end)`, không dùng `now()`.
  Giờ chạy thật đổi được, ngày dữ liệu thì cố định.
- Ghi idempotent (DELETE + INSERT, hoặc upsert / MERGE) thì retry, Clear, trigger tay, backfill
  đều an toàn. Bản không idempotent: xem `non_idempotent_insert_experiment.py`.
"""
from datetime import datetime

from airflow.sdk import CronDataIntervalTimetable, dag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


@dag(
    dag_id="idempotent_daily_sales",
    # Backfill chỉ tạo được run từ start_date trở đi
    start_date=datetime(2026, 11, 20),
    # 00:00 UTC mỗi ngày (= 07:00 giờ VN), xử lý NGÀY HÔM TRƯỚC.
    # Không dùng "@daily": trên Airflow 3 nó cho data interval dài 0 (start == end).
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    # Bật DAG không tự chạy bù ngày cũ; muốn chạy bù thì dùng backfill
    catchup=False,
    tags=["idempotent", "backfill"],
    doc_md=__doc__,
)
def idempotent_daily_sales():
    SQLExecuteQueryOperator(
        task_id="nap_doanh_thu_ngay",
        # Host/user/password nằm trong Connection, không nằm trong code
        conn_id="sales_dw",
        # Jinja điền ngày của RUN ĐÓ ngay trước khi chạy (xem tab Rendered Templates):
        #   data_interval_start      -> 2026-12-03 00:00:00+00:00
        #   data_interval_end        -> 2026-12-04 00:00:00+00:00
        #   data_interval_start | ds -> 2026-12-03
        sql="""
            -- 1) Xóa kết quả cũ của ngày này (lần đầu thì không có gì để xóa)
            DELETE FROM daily_sales
            WHERE sale_date = '{{ data_interval_start | ds }}';

            -- 2) Tính lại từ dữ liệu thô. Khoảng nửa mở [start, end):
            --    lấy đơn lúc 00:00 ngày đó, KHÔNG lấy đơn 00:00 ngày hôm sau.
            INSERT INTO daily_sales (sale_date, total_orders, total_amount)
            SELECT '{{ data_interval_start | ds }}'::date, COUNT(*), COALESCE(SUM(amount), 0)
            FROM orders_raw
            WHERE order_ts >= '{{ data_interval_start }}'
              AND order_ts <  '{{ data_interval_end }}';
        """,
    )


idempotent_daily_sales()
