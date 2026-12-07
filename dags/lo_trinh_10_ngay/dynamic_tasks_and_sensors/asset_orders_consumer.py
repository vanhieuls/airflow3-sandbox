"""
# Assets: DAG consumer tự chạy khi producer có dữ liệu mới

Đi cặp với `asset_orders_producer.py`.

## Mục đích
Thử kiểu lập lịch thứ ba: **chạy theo dữ liệu**. Hai kiểu trước là chạy theo giờ (cron) và trigger tay.
- Producer (`load_orders`, có `outlets=[orders]`) chạy **thành công** → Airflow ghi một
  **asset event** "sales_orders vừa được cập nhật" vào bảng `asset_event`.
- Consumer (`schedule=[orders]`) không có giờ chạy. Scheduler thấy event mới thì tạo run.
- Producer **không hề nhắc tới** consumer. Thêm consumer mới chỉ cần `schedule=[orders]`.

```
producer: load_orders ✅ ──► asset_event "sales_orders"
                                 │ scheduler thấy event
                                 ▼
                   consumer: run asset_triggered → build_report
```

## Cách làm
1. Unpause **cả hai** DAG.
2. Trigger producer 1 lần, rồi không làm gì thêm. Xem consumer có tự chạy không.
3. Xem menu **Assets** trên UI: producer → `sales_orders` → consumer.
4. Để consumer **bật**, trigger producer **3 lần**, rồi đếm số run của consumer.
5. **Pause** consumer, trigger producer 3 lần, rồi unpause consumer.
6. Tạm thêm `raise ValueError("loi")` vào `load_orders`, rồi trigger producer.
7. Tạm đổi tên asset trong consumer thành `Asset("sales_order")` (thiếu chữ `s`).

## Câu hỏi
1. Run của consumer thuộc **loại gì** (run type)? Khác gì `manual`?
2. Consumer **bật**, producer chạy 3 lần: consumer chạy mấy lần? Log ghi mấy lần cập nhật?
3. Consumer **pause** trong lúc producer chạy 3 lần, sau đó unpause: consumer có chạy bù không?
4. Producer **fail** thì consumer có chạy không?
5. Đặt **sai tên** asset (`sales_order`) thì chuyện gì xảy ra?

## Kết luận

1. Run type là **`asset_triggered`**, do **scheduler** tự tạo.
   - Producer xong lúc 19:42:45, consumer `asset_triggered__...` chạy lúc 19:42:46, tức sau khoảng 1 giây.
   - Run này có `logical_date` rỗng (None), vì nó chạy theo dữ liệu chứ không theo lịch.
     Run `manual` (bấm Trigger) thì có `logical_date`.
   - Khi trigger tay consumer (19:40:36), `triggering_asset_events` **rỗng**,
     nên log không có dòng "Chay vi asset...".
2. Consumer **bật**, producer chạy 3 lần (19:43:55, 19:43:59, 19:44:04):
   - Kết quả: **3 event, 3 run consumer**, mỗi run ghi `co 1 lan cap nhat moi`.
   - Lý do là mặc định `batch_asset_events=False`: mỗi event là một run.
   - Dự đoán ban đầu "1 run, 3 lần cập nhật" là **sai**.
3. Consumer **pause**, producer chạy 3 lần (event 20, 21, 22), rồi unpause lúc 19:45:46:
   - `asset_dag_run_queue` **trống**, và sau 60 giây consumer **không chạy bù**.
   - Event chỉ được xếp hàng cho consumer **đang bật** (`airflow/assets/manager.py`).
     Ba event vẫn nằm trong `asset_event` và vẫn thấy trên trang Assets.
   - Lần Hiếu tự chạy lúc 19:40 cũng cho thấy điều này: producer chạy lúc consumer còn pause,
     ra event 15, nhưng không có run `asset_triggered` nào.
4. Producer **fail** (tạm thêm `raise`, run 19:47:02 bị `failed`):
   - **Không có** event mới (bảng vẫn dừng ở id 22) và consumer **không chạy**.
   - Event chỉ được gửi kèm thông điệp báo thành công (`SucceedTask`).
5. Consumer đổi tên thành **`sales_order`**:
   - DB có thêm asset id 40 `sales_order`, tách khỏi id 39 `sales_orders`.
   - Producer chạy lúc 19:49:16 ra event 23 cho `sales_orders`, nhưng consumer **không chạy**.
   - Airflow **không báo lỗi** (`import_error` = 0).
   - Sau khi sửa lại tên và chạy lúc 19:51:22, consumer lại chạy bình thường.
   - Cách tránh: khai báo asset ở **một file dùng chung** rồi import vào cả hai DAG.

**Ghi nhớ:**
- Pause nghĩa là **bỏ qua** event, không phải "để dành chạy sau".
- Mặc định mỗi event là một run.
- Chỉ task **thành công** mới tạo event.
- Tên asset sai thì hai bên không bao giờ gặp nhau, và Airflow không báo lỗi.
"""

from datetime import datetime

from airflow.sdk import Asset, dag, get_current_context, task

orders = Asset("sales_orders")  # cùng tên với bên producer


@dag(
    dag_id="asset_orders_consumer",
    start_date=datetime(2026, 1, 1),
    schedule=[orders],  # KHÔNG có giờ: chạy khi orders được cập nhật
    tags=["assets"],
    doc_md=__doc__,
)
def asset_orders_consumer():

    @task
    def build_report():
        events = get_current_context()["triggering_asset_events"]
        for asset, evs in events.items():
            print(f"Chay vi asset {asset.name} co {len(evs)} lan cap nhat moi")
        print("Dang lam bao cao doanh thu tu bang orders...")

    build_report()


asset_orders_consumer()