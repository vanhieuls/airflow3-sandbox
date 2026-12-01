"""
# Tắt từng thành phần của Airflow

Mục đích: tắt lần lượt dag-processor, scheduler, worker rồi trigger DAG này để biết
mỗi thành phần chết thì triệu chứng là gì. Hai task `chao` và `tam_biet` độc lập nhau.

Câu hỏi 1: Tắt dag-processor (`docker compose stop airflow-dag-processor`) rồi sửa `PHIEN_BAN`
thành "phien ban 2". UI có cập nhật không? Trigger lúc đó thì log in "phien ban 1" hay "phien ban 2"?

Kết luận: 
- UI và scheduler đọc DAG từ DB, mà chỉ dag-processor mới cập nhật DB.
- Worker đọc file trên đĩa. Phiếu giao việc không chứa code, chỉ chứa đường dẫn file.
- Bundle local không có version nên hai bên lệch nhau mà không báo lỗi.

Câu hỏi 2: Trong lúc dag-processor vẫn tắt, đổi tên hàm `chao` thành `chao_moi` rồi trigger lại.
Task có chạy được không?

Kết luận: Không. Log báo `Task not found in Dag during start up`, đã thử lại 3 lần (mỗi lần cách 60 giây) rồi mới failed.
- Scheduler vẫn gửi phiếu "chạy chao" theo DB cũ, nhưng file mới không còn task đó.
- Lỗi nằm trong nhóm log Pre Execute, tức là code task chưa hề chạy.

Câu hỏi 3: Bật lại dag-processor (`docker compose start airflow-dag-processor`), chờ khoảng 1 phút.
UI có cập nhật không?

Kết luận: Có cập nhật, các lần chạy sau gắn với version mới. Grid hiện vạch vàng ở chỗ đổi version.

Câu hỏi 4: Tắt scheduler (`docker compose stop airflow-scheduler`). UI còn vào được không?
Bấm Trigger có được không? Nếu được thì DAG run đứng ở trạng thái nào?

Kết luận: UI và nút Trigger vẫn dùng được, nhưng DAG run kẹt ở queued, task ở No Status.
- Trigger chỉ là api-server ghi một dòng vào DB. Chuyển trạng thái và gửi phiếu là việc của scheduler.
- Bật scheduler lại thì run tự chạy tiếp.

Câu hỏi 5: Tắt worker (`docker compose stop airflow-worker`), trigger 2 DAG.
Vì sao Flower báo Redis có 3 phiếu chứ không phải 2?

Kết luận: Mỗi phiếu là một task. DAG này có 2 task độc lập nên ra 2 phiếu, DAG kia chỉ có task đầu sẵn sàng nên ra 1 phiếu.
- Phiếu nằm chờ trong Redis. Bật worker lại thì worker tự kéo phiếu về (pull).

Tóm lại: scheduler quyết định chạy cái gì, khi nào (theo DB); worker quyết định chạy code nào
(theo file). Dag-processor giữ cho hai bên khớp nhau.
"""
from datetime import datetime

from airflow.sdk import dag, task

PHIEN_BAN = "phien ban 1"  


@dag(
    dag_id="component_failure_experiment",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["kien-truc", "lam-hong"],
    doc_md=__doc__,
)
def component_failure_experiment():

    @task
    def chao():
        print(f"Xin chao tu worker! {PHIEN_BAN}")
        return PHIEN_BAN  # hiện ở dòng "Returned value was" và tab XCom

    @task
    def tam_biet():
        print("Tam biet")

    chao()
    tam_biet()


component_failure_experiment()
