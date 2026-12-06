"""
# INSERT thuần: bản KHÔNG idempotent

Mục đích: cố ý bỏ câu DELETE trong `idempotent_daily_sales.py`, chỉ INSERT thuần,
để thấy chạy lại một ngày làm dữ liệu bị nhân lên.
Ghi vào bảng riêng `daily_sales_bad` (cùng cấu trúc `daily_sales`) để không làm bẩn bảng thật.

Đếm:
`docker compose exec postgres psql -U airflow -d sales_dw -c "SELECT sale_date, count(*) AS so_dong, sum(total_amount) AS tong_tien FROM daily_sales_bad GROUP BY sale_date;"`

Câu hỏi: Unpause DAG (chạy 1 run), rồi Clear task 3 lần. `daily_sales_bad` có bao nhiêu dòng
cho ngày đó? Dashboard SUM theo ngày sẽ báo doanh thu bao nhiêu?

Kết luận:
- Sau 1 lần chạy + 3 lần Clear: ngày 03/12 có 4 dòng giống hệt nhau (24 đơn / 3000 mỗi dòng),
  chỉ khác `loaded_at`. SUM theo ngày ra 12000 thay vì 3000: sai gấp 4 lần.
- Task lần nào cũng success, log không báo gì bất thường. Lỗi chỉ lộ ra khi kiểm tra dữ liệu.
- Cùng lúc đó `daily_sales` (bản có DELETE) vẫn chỉ 1 dòng cho 03/12 dù đã chạy lại 5 lần.
- Ngoài thực tế, chạy lại là chuyện chắc chắn xảy ra: retry, Clear, trigger tay, backfill.
  INSERT thuần + chạy lại = số liệu sai âm thầm. Cách sửa: DELETE + INSERT trong 1 transaction,
  hoặc upsert (`INSERT ... ON CONFLICT DO UPDATE`, MERGE) trên khóa `sale_date`.
"""
from datetime import datetime

from airflow.sdk import CronDataIntervalTimetable, dag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


@dag(
    dag_id="non_idempotent_insert_experiment",
    start_date=datetime(2026, 11, 20),
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    catchup=False,
    tags=["idempotent", "lam-hong"],
    doc_md=__doc__,
)
def non_idempotent_insert_experiment():
    SQLExecuteQueryOperator(
        task_id="nap_doanh_thu_ngay_sai",
        conn_id="sales_dw",
        # KHÔNG có DELETE -> mỗi lần chạy lại là CỘNG THÊM 1 dòng
        sql="""
            INSERT INTO daily_sales_bad (sale_date, total_orders, total_amount)
            SELECT '{{ data_interval_start | ds }}'::date, COUNT(*), COALESCE(SUM(amount), 0)
            FROM orders_raw
            WHERE order_ts >= '{{ data_interval_start }}'
              AND order_ts <  '{{ data_interval_end }}';
        """,
    )


non_idempotent_insert_experiment()
