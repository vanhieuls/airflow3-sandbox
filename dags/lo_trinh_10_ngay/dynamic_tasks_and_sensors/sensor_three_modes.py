"""
# Sensor: cùng chờ một file theo 3 cách (poke, reschedule, deferrable)

Mục đích: thấy tận mắt vì sao sensor `poke` chờ lâu "ăn" slot của worker, `reschedule` nhả slot nhưng
phải khởi động lại mỗi lần kiểm tra, còn `deferrable` giao việc chờ cho triggerer.

Chuẩn bị: connection `fs_default` kiểu `fs`
(`docker compose exec airflow-scheduler airflow connections add fs_default --conn-type fs`).

Cách làm: trigger DAG khi CHƯA có file, quan sát Grid, Flower (:5555) và
`docker compose logs airflow-triggerer --since 5m`. Sau đó tạo file tín hiệu
(`New-Item -ItemType File ...\\data\\orders_ready.txt`) trong vòng `timeout` 30 phút.
Muốn chạy lại thì xóa file rồi trigger run mới.

Câu hỏi:
1. Lúc chờ, mỗi sensor ở trạng thái gì, có chiếm slot không?
2. Log của `wait_reschedule` có bao nhiêu lần Pre Execute? Vì sao?
3. Khi file xuất hiện, sensor nào xanh trước?
4. Không có file thì sao?
5. 20 sensor `poke` mà worker chỉ có 16 slot thì sao? Nếu cả 20 là deferrable thì sao?

Kết luận:
1. `wait_poke`: running suốt, giữ 1 slot (Flower luôn có 1 task active). `wait_reschedule`: phần lớn
   thời gian `up_for_reschedule`, chỉ chiếm slot vài giây mỗi lần kiểm tra. `wait_deferrable`: `deferred`,
   không chiếm slot; log triggerer ghi `1 triggers currently running`.
2. Bằng số lần kiểm tra (lần chạy 07/12 00:08: 13 lần kiểm tra, 13 lần Pre Execute). Mỗi lần chưa có file,
   task kết thúc và trả slot; lần sau phải tạo subprocess, mở bundle, parse lại file DAG từ đầu.
   So sánh: `poke` 13 lần kiểm tra / 1 Pre Execute; `deferrable` 1 lần kiểm tra trên worker / 2 Pre Execute
   (lúc bắt đầu và lúc quay lại sau khi triggerer báo có file), phần chờ còn lại do triggerer lo.
3. File tạo lúc 00:12:28 → `wait_poke` xanh 00:12:29, `wait_deferrable` 00:12:32 (triggerer báo,
   task chạy tiếp trên worker), `wait_reschedule` 00:12:36 (chờ tới lượt kiểm tra kế tiếp), `load_orders` 00:12:37.
4. Hết `timeout` thì fail (lần chạy 06/12 23:21 → 23:51): `poke` và `reschedule` báo `AirflowSensorTimeout`,
   `deferrable` báo `Trigger timeout`, `load_orders` thành `upstream_failed`. Lần đó cả ba còn kiểm tra
   sai đường dẫn (thiếu `lo_trinh_10_ngay/`), nên dù có tạo file đúng chỗ cũng không thấy.
5. (Suy luận, chưa chạy thử) 20 `poke`: 16 sensor chiếm hết slot, 4 sensor còn lại và mọi task khác kẹt
   ở `queued` tới khi có sensor xong hoặc hết timeout. 20 deferrable: mỗi sensor chỉ chiếm slot vài giây
   rồi `deferred`, triggerer canh cả 20 (sandbox chứa tối đa 1000 trigger), task khác chạy bình thường.
   20 `reschedule`: không giữ slot nhưng ~1 lần khởi động task mỗi giây, tốn worker, scheduler và DB.
- Chờ ngắn: `poke`. Chờ lâu hoặc chờ nhiều: `deferrable`. `reschedule` khi sensor không có bản deferrable.
"""
from datetime import datetime

from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag, task

# File "tín hiệu": khi file này xuất hiện nghĩa là "đơn hàng hôm nay đã sẵn sàng".
# Trên Windows nó nằm ở: airflow3-sandbox\dags\lo_trinh_10_ngay\dynamic_tasks_and_sensors\data\orders_ready.txt
FILE_PATH = "/opt/airflow/dags/lo_trinh_10_ngay/dynamic_tasks_and_sensors/data/orders_ready.txt"

@dag(
    dag_id="sensor_three_modes",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    tags=["sensors"],
    doc_md=__doc__,
)
def sensor_three_modes():
    common = dict(
        filepath=FILE_PATH,
        fs_conn_id="fs_default",  # connection kiểu "File (path)" phải tạo trước
        poke_interval=20,         # cứ 20 giây kiểm tra 1 lần
        timeout=30 * 60,          # chờ tối đa 30 phút rồi fail
    )

    # Cùng chờ MỘT file, nhưng ba cách chờ khác nhau:
    wait_poke = FileSensor(task_id="wait_poke", mode="poke", **common)
    wait_reschedule = FileSensor(task_id="wait_reschedule", mode="reschedule", **common)
    wait_deferrable = FileSensor(task_id="wait_deferrable", deferrable=True, **common)

    @task
    def load_orders():
        print("Co file roi, bat dau nap don hang!")

    [wait_poke, wait_reschedule, wait_deferrable] >> load_orders()


sensor_three_modes()