"""
# Fan-out 30 task trên CeleryExecutor: các tầng giới hạn concurrency

Mục đích: tạo 30 mapped task (mỗi task `sleep(10)`) để thấy mỗi task Airflow là một
Celery task, và biết tầng giới hạn nào quyết định số task chạy cùng lúc.
Hai DAG giống hệt nhau, chỉ khác `max_active_tasks` (16 mặc định so với 50).

Cấu hình sandbox liên quan:
- `[celery] worker_concurrency = 16`: mỗi worker có 16 slot.
- `[core] parallelism = 32`: toàn hệ thống chạy tối đa 32 task.
- `[core] max_active_tasks_per_dag = 16`: mỗi DAG chạy tối đa 16 task (DAG có thể tự nâng bằng `max_active_tasks`).

Câu hỏi 1: Trước khi trigger, mở Flower (http://localhost:5555), tab Workers. Có bao nhiêu worker?

Kết luận: 1 worker (container `airflow-worker`), cột Active = 0.

Câu hỏi 2: Trigger DAG, mở tab Tasks của Flower. Mỗi task Airflow hiện ra dưới dạng gì?

Kết luận: Mỗi task instance là một Celery task tên `execute_workload`.
- 30 mapped task thì có 30 Celery task. Đây là tên task mà CeleryExecutor của Airflow 3 đăng ký
  (`airflow/providers/celery/executors/celery_executor_utils.py`).

Câu hỏi 3: Có bao nhiêu task chạy cùng lúc: 30, 16 hay 32?

Kết luận: 16. Flower báo Active = 16.
- Với 1 worker, tầng nhỏ nhất là `worker_concurrency = 16`.
- Trên UI trông như 30 ô đang chạy, nhưng thực ra là 16 ô running và 14 ô queued (hai màu gần giống nhau).
  Rê chuột lên từng ô để xem trạng thái chính xác.

Câu hỏi 4: Với 1 worker, DAG `fanout_concurrency_max50` có nhanh hơn `fanout_concurrency_default` không?
14 task còn lại chờ ở đâu?

Kết luận: Không nhanh hơn. Cả hai đều chạy 2 đợt × 10 giây (`default` 24,8 giây, `max50` 27,1 giây).
Khác nhau ở chỗ 14 task còn lại chờ:
- `default`: scheduler chỉ gửi 16 phiếu. 14 task còn lại ở trạng thái scheduled, chưa có phiếu.
  Đợt 1 xong (khoảng giây 11) thì scheduler mới gửi tiếp (giây 12-13).
- `max50`: scheduler gửi cả 30 phiếu (giây 0-2). 14 phiếu nằm chờ trong Redis ở trạng thái queued,
  slot nào rảnh thì worker kéo phiếu tiếp (giây 13-16).
- Số liệu đo khi hai DAG còn mang tên cũ `ngay6_fanout_mac_dinh` và `ngay6_fanout_50`.
- Nâng `max_active_tasks` không tăng tốc khi worker là tầng hẹp nhất, nó chỉ chuyển chỗ chờ
  từ scheduler sang Redis.

Câu hỏi 5 (Bài 3): Scale lên 3 worker
(`docker compose --profile flower up -d --scale airflow-worker=3`) rồi chạy lại cả hai DAG.
DAG nào nhanh hơn?

Kết luận: CHƯA ĐO. Đây là dự đoán, cần chạy để kiểm chứng.
- 3 worker × 16 = 48 slot, nên tầng worker không còn hẹp nhất.
- `default`: vẫn bị chặn ở `max_active_tasks_per_dag = 16`, nên vẫn chạy 2 đợt (khoảng 25 giây).
  Nhiều worker không giúp được gì.
- `max50`: cả 30 task chạy cùng lúc, nằm rải trên 3 worker (cột `hostname` có 3 giá trị),
  nên dự đoán chỉ còn 1 đợt (khoảng 12 giây).
- Muốn nhanh thì phải nới đúng tầng hẹp nhất. Lúc này tầng đó là giới hạn của DAG, không còn là worker.

Câu hỏi 6 (Bài 4): Đang chạy `fanout_concurrency_default` thì tắt Redis
(`docker compose stop redis`), chờ một lúc rồi bật lại (`docker compose start redis`).
Chuyện gì xảy ra với 30 task?

Kết luận: Phần lớn task success. Một số task failed với lỗi "Hostname not available for worker".
Lần 06:30 có 2 task failed, lần 06:51 có 14 task failed.

Số phận của task tùy vào lúc Redis tắt nó đang ở đâu:
- Đang running trên worker: chạy xong bình thường, vì worker báo kết quả qua Execution API
  (api-server), không cần Redis.
- Phiếu đã nằm trong Redis nhưng chưa ai lấy: Redis lưu xuống đĩa (RDB) trước khi tắt,
  bật lại thì phiếu vẫn còn và worker chạy tiếp.
- Còn scheduled: scheduler chưa gửi, task chỉ nằm chờ.
- Được gửi đúng lúc Redis đang tắt: FAILED.

Vì sao task failed: "queued" chỉ là trạng thái ghi trong DB. Sau đó CeleryExecutor mới gửi
phiếu vào Redis. Redis tắt nên gửi hỏng, thử 3 lần (khoảng 22 giây) rồi báo failed.
Task chưa từng tới worker, nên cột `hostname` trống, không có log, và UI báo
"Hostname not available". Đây không phải lỗi cấu hình `hostname_callable`.

Vì sao lúc 2, lúc 14: scheduler chỉ gửi thêm task khi có chỗ trống trong giới hạn
16 task/DAG, nên số task failed bằng số chỗ trống xuất hiện trong lúc Redis tắt.
- Lần 06:30: Redis tắt khoảng 2 giây sau khi gửi, worker mới lấy được 2 phiếu (task 0, 13),
  14 phiếu còn kẹt trong Redis. Chỉ 2 task chạy xong, nên chỉ task 16, 17 bị gửi và failed.
  Lần thử cuối hỏng lúc 06:30:47.1, Redis bật lại lúc 06:30:47.4.
- Lần 06:51: worker đã lấy đủ 16 phiếu trước khi Redis tắt. Cả 16 task chạy xong nên giải
  phóng 16 chỗ, và 14 task còn lại bị gửi vào Redis đang tắt, cả 14 failed.

Phòng hờ: đặt `retries` cho task để task failed tự chạy lại, hoặc bấm Clear task failed trên UI.
Dự đoán chưa kiểm chứng: với `max50`, cả 30 phiếu vào Redis ngay từ đầu nên tắt Redis
không làm task nào failed, chỉ làm chạy chậm lại.

Lệnh xem từng task (chỉ đọc DB, trong Airflow 3.4 cột map_index đổi tên thành region_index):
    docker compose exec postgres psql -U airflow -d airflow -c "select run_id, region_index, state, hostname, queued_dttm, start_date, end_date from task_instance where dag_id = 'fanout_concurrency_default' order by run_id, region_index;"

Lệnh lấy thời gian chạy (chỉ đọc DB):
    docker compose exec postgres psql -U airflow -d airflow -c "select dag_id, start_date, end_date - start_date as thoi_gian from dag_run where dag_id like 'fanout_concurrency%' order by start_date;"

Tóm lại: một task chỉ chạy khi qua được mọi tầng giới hạn
(parallelism, max_active_tasks của DAG, pool, slot của worker), và tầng nhỏ nhất quyết định.
Muốn nhanh hơn phải nới đúng tầng đó. Bài 3 thử nới tầng worker bằng
`docker compose --profile flower up -d --scale airflow-worker=3`.
"""
import time
from datetime import datetime

from airflow.sdk import dag, task


@task
def ngu(i: int):
    time.sleep(10)  # giả lập một việc mất 10 giây
    return i


# DAG 1: dùng giới hạn mặc định (16 task cùng lúc mỗi DAG)
@dag(
    dag_id="fanout_concurrency_default",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["celery", "concurrency"],
    doc_md=__doc__,
)
def fanout_concurrency_default():
    ngu.expand(i=list(range(30)))  # tạo 30 bản sao của task ngu (mapped task)


# DAG 2: nâng giới hạn lên 50 task cùng lúc
@dag(
    dag_id="fanout_concurrency_max50",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["celery", "concurrency"],
    max_active_tasks=50,
    doc_md=__doc__,
)
def fanout_concurrency_max50():
    ngu.expand(i=list(range(30)))


fanout_concurrency_default()
fanout_concurrency_max50()
