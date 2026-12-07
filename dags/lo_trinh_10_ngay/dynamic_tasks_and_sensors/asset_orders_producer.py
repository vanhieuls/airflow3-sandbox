"""
# Assets: DAG producer cập nhật `sales_orders`

Đi cặp với `asset_orders_consumer.py`. **Mục đích, cách làm, câu hỏi và kết luận nằm ở file consumer.**

Tóm tắt: khi `load_orders` chạy **thành công**, Airflow ghi một asset event cho `sales_orders`.
Scheduler thấy event đó thì tạo run `asset_triggered` cho mọi DAG có `schedule=[orders]`.
Nếu task fail thì không có event nào được ghi.
"""

from datetime import datetime

from airflow.sdk import Asset, dag, task

# Asset chỉ là một CÁI TÊN cho "bảng orders". Airflow không đọc dữ liệu ở đó.
orders = Asset("sales_orders")


@dag(
    dag_id="asset_orders_producer",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # producer chạy thủ công 
    tags=["assets"],
    doc_md=__doc__,
)
def asset_orders_producer():

    @task(outlets=[orders])  # chạy THÀNH CÔNG -> ghi "orders vừa được cập nhật"
    def load_orders():
        print("Da nap xong don hang hom nay vao bang orders")
    load_orders()


asset_orders_producer()