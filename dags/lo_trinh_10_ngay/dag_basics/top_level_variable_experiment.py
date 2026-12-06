"""
# Variable.get ở top-level

Mục đích: thấy code ở top-level chạy lúc nào, ai chạy, và hậu quả khi nó lỗi.

Lưu ý: file này CỐ Ý gọi `Variable.get("ngay2_cau_hinh")` ở top-level, không có default.
Chưa tạo Variable thì DAG báo lỗi import. Tạo trên UI: Admin -> Variables -> `ngay2_cau_hinh` = `hello`.

Câu hỏi 1: Tạo Variable `ngay2_cau_hinh` = `hello` rồi trigger DAG. Log task in ra gì ở dòng
`[TOP-LEVEL]` và dòng `[TRONG TASK]`?

Kết luận: Cả hai dòng đều in `hello`.
- Top-level là code nằm ngoài `@task`. Nó chạy mỗi lần file được parse: dag-processor ~30 giây/lần
  và worker mỗi lần task khởi động. Vì vậy dòng top-level cũng có trong log task.
- Đọc Variable ở top-level là một lần đọc DB sau mỗi lần parse, kể cả khi không ai chạy DAG.
- Quy tắc: top-level chỉ để import và khai báo DAG/task; Variable, DB, API, file đặt trong task.

Câu hỏi 2: Xóa Variable trên UI rồi chờ khoảng 1 phút. DAG sẽ ra sao?

Kết luận: Cả file lỗi import (`airflow dags list-import-errors` báo thiếu Variable)
và DAG không dùng được nữa; `default` đặt trong task không cứu được vì lỗi xảy ra ở top-level.
"""
from datetime import datetime

from airflow.sdk import Variable, dag, task

# TOP-LEVEL: chạy MỖI LẦN file được parse (dag-processor ~30s/lần + worker mỗi lần task khởi động)
CAU_HINH_TOP = Variable.get("ngay2_cau_hinh")
print(f"[TOP-LEVEL] doc Variable luc parse: {CAU_HINH_TOP}")


@dag(
    dag_id="top_level_variable_experiment",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["lam-hong"],
    doc_md=__doc__,
)
def top_level_variable_experiment():

    @task
    def doc_trong_task():
        # TRONG TASK: chỉ chạy khi task chạy; có default nên Variable mất cũng không vỡ task
        gia_tri = Variable.get("ngay2_cau_hinh", default="(chua tao Variable)")
        print(f"[TRONG TASK] {gia_tri}")
        print(f"[TOP-LEVEL ] {CAU_HINH_TOP}")

    doc_trong_task()


top_level_variable_experiment()
