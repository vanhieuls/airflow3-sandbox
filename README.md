# Airflow 3 Sandbox

Sandbox **Apache Airflow 3.4.0** chạy bằng Docker Compose với **CeleryExecutor**, kèm các bài tập
tự làm để hiểu kiến trúc Airflow 3 và cách nó phân tán công việc ra worker.

Chạy:
```
echo AIRFLOW_UID=50000 > .env
docker compose up airflow-init
docker compose --profile flower up -d
```
UI: http://localhost:8080 (`airflow` / `airflow`), Flower: http://localhost:5555

```
dags/ ─► dag-processor ─► Postgres (metadata DB) ◄─► scheduler ─► Redis ─► celery worker ─► chạy task
                                   ▲                                              │
                                   └──── api-server (UI :8080, Execution API) ◄───┘ báo trạng thái, XCom
```

| Thành phần | Vai trò |
|---|---|
| **dag-processor** | Đọc file DAG (~30 giây/lần), ghi cấu trúc DAG vào DB |
| **scheduler** | Quyết định task nào chạy, khi nào; gửi phiếu giao việc vào Redis |
| **Redis** | Hộp thư chứa phiếu; worker tự vào lấy |
| **worker** | Vỏ Celery nhận phiếu (16 slot) + ruột Airflow mở file DAG và chạy task |
| **api-server** | UI, REST API và Execution API. Task không chạm DB, mọi thứ đi qua đây |
| **Flower** (:5555) | Màn hình xem tầng Celery: worker, slot, queue |

## Bài tập

Các bài tập nằm trong `dags/lo_trinh_10_ngay/`, chia theo chủ đề: `architecture/`, `dag_basics/`,
`scheduling/`, `idempotency/`, `dynamic_tasks_and_sensors/`. Mỗi file là một bài. Mục đích, câu hỏi và kết luận nằm ngay ở đầu file
(cũng hiện trên UI, tab **Docs** của DAG).

| File | Nội dung |
|---|---|
| [`component_failure_experiment.py`](dags/lo_trinh_10_ngay/architecture/component_failure_experiment.py) | Tắt dag-processor, scheduler, worker để xem triệu chứng của từng thành phần |
| [`tutorial_bash_operator.py`](dags/lo_trinh_10_ngay/dag_basics/tutorial_bash_operator.py) | Tutorial Airflow 101: `DAG`, `BashOperator`, `default_args`, Jinja |
| [`taskflow_xcom_params_branching.py`](dags/lo_trinh_10_ngay/dag_basics/taskflow_xcom_params_branching.py) | TaskFlow, XCom, Params, `@task.branch`, trigger rule |
| [`large_xcom_experiment.py`](dags/lo_trinh_10_ngay/dag_basics/large_xcom_experiment.py) | Đẩy XCom ~50 MB để thấy vì sao XCom chỉ dành cho dữ liệu nhỏ |
| [`top_level_variable_experiment.py`](dags/lo_trinh_10_ngay/dag_basics/top_level_variable_experiment.py) | `Variable.get` ở top-level: chạy mỗi lần parse, thiếu Variable là hỏng cả DAG |
| [`schedule_logical_date.py`](dags/lo_trinh_10_ngay/scheduling/schedule_logical_date.py) | `logical_date`, data interval, `run_after` và giờ chạy thật; catchup và trigger tay |
| [`vn_timezone_cron_experiment.py`](dags/lo_trinh_10_ngay/scheduling/vn_timezone_cron_experiment.py) | Viết cron, lịch theo giờ `Asia/Ho_Chi_Minh` so với UTC trong log, khi nào dùng `interval` |
| [`idempotent_daily_sales.py`](dags/lo_trinh_10_ngay/idempotency/idempotent_daily_sales.py) | Pipeline Postgres theo `data_interval`, ghi idempotent (DELETE + INSERT), Clear nhiều lần, `airflow backfill create` |
| [`non_idempotent_insert_experiment.py`](dags/lo_trinh_10_ngay/idempotency/non_idempotent_insert_experiment.py) | Bỏ DELETE, INSERT thuần: chạy lại làm doanh thu nhân đôi |
| [`mapping_branch_revenue.py`](dags/lo_trinh_10_ngay/dynamic_tasks_and_sensors/mapping_branch_revenue.py) | Dynamic task mapping: fan-out theo chi nhánh rồi gom doanh thu |

Lưu ý: DAG `top_level_variable_experiment` cố ý báo lỗi import cho tới khi tạo Variable
`ngay2_cau_hinh` (UI → Admin → Variables).

Lưu ý: hai DAG idempotent cần database `sales_dw` (bảng `orders_raw`, `daily_sales`, `daily_sales_bad`)
và Connection `sales_dw`. Cách tạo ghi ở đầu file `idempotent_daily_sales.py`.

## Chưa làm

- Viết lại bài TaskFlow bằng `PythonOperator`/`BranchPythonOperator` để so sánh.
- Đo kích thước bảng `xcom_v2` sau bài XCom lớn; thử `kieu = lap_lai`.
- Lịch và thời gian: task tính ngày nghiệp vụ theo giờ VN;
  câu SQL theo ngày VN kèm backfill; chạy thử timetable có `interval`; trigger khi `logical_date` là `None`.
