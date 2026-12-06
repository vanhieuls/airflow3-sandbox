"""
# XCom quá lớn

Mục đích: cố ý đẩy một XCom ~50 MB để thấy vì sao XCom chỉ dành cho dữ liệu nhỏ.

Đo bảng XCom trước và sau khi trigger:
`docker compose exec postgres psql -U airflow -d airflow -c "select pg_size_pretty(pg_total_relation_size('xcom_v2'));"`

Câu hỏi: Trả về một chuỗi ~50 MB qua XCom thì task sẽ success hay lỗi? Nếu lỗi thì lỗi ở đâu
(task, api-server hay DB)? Bảng XCom phình lên bao nhiêu?

Kết luận: Task vẫn success (Airflow 3.4 không giới hạn kích thước XCom), nhưng chậm hẳn:
`tao_xcom_to` ~2.3 giây, `doc_xcom_to` ~5 giây, trong khi XCom nhỏ chỉ vài trăm ms.
- XCom nằm trong bảng `xcom_v2` của metadata DB và đi qua api-server. Hai thành phần này dùng chung
  cho mọi DAG và UI, nên một XCom lớn làm chậm cả hệ thống.
- Dữ liệu lớn: ghi ra file/S3, chỉ truyền đường dẫn qua XCom.
- xóa các DAG run của DAG này, XCom sễ bị xóa theo.
"""
import base64
import os
from datetime import datetime

from airflow.sdk import Param, dag, task


@dag(
    dag_id="large_xcom_experiment",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["lam-hong"],
    params={
        "so_mb": Param(50, type="integer", minimum=1, maximum=100, description="Kich thuoc XCom (MB)"),
        "kieu": Param("ngau_nhien", type="string", enum=["ngau_nhien", "lap_lai"],
                      description="ngau_nhien = kho nen, lap_lai = 'xxxx...' de nen"),
    },
    doc_md=__doc__,
)
def large_xcom_experiment():

    @task(show_return_value_in_logs=False)  # không in 50 MB ra log
    def tao_xcom_to(params=None):
        so_byte = params["so_mb"] * 1_000_000
        if params["kieu"] == "lap_lai":
            du_lieu = "x" * so_byte
        else:
            du_lieu = base64.b64encode(os.urandom(so_byte * 3 // 4)).decode()  # gần như không nén được
        print(f"Tao chuoi {len(du_lieu):,} ky tu (~{len(du_lieu) / 1e6:.0f} MB), kieu={params['kieu']}")
        return du_lieu  # -> XCom: đi qua Execution API vào bảng xcom_v2

    @task
    def doc_xcom_to(du_lieu):  # worker phải kéo nguyên 50 MB về
        print(f"Nhan duoc {len(du_lieu):,} ky tu tu XCom")

    doc_xcom_to(tao_xcom_to())


large_xcom_experiment()
