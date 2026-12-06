"""
# TaskFlow, XCom, Params, Branch

Mục đích: viết DAG kiểu TaskFlow có truyền dữ liệu qua XCom, nhận params khi trigger,
rẽ nhánh bằng `@task.branch` và gom nhánh bằng trigger rule.

    tao_du_lieu -> thong_ke -> chon_bao_cao -+-> bao_cao_nhanh  -+
                                             +-> bao_cao_day_du -+-> ket_thuc

Câu hỏi 1: Trigger 2 lần, mỗi lần chọn một `che_do` khác nhau trong form.
Nhánh nào chạy, nhánh nào bị skipped?

Kết luận: Chọn `nhanh` thì `bao_cao_day_du` bị skipped và ngược lại; `ket_thuc` vẫn success.
- `return` là đẩy XCom; `thong_ke(tao_du_lieu())` vừa truyền dữ liệu vừa tạo thứ tự chạy.
- Khai báo tham số `params` trong hàm thì Airflow tự truyền giá trị nhập lúc trigger.
- `@task.branch` trả về `task_id` của nhánh được chạy.

Câu hỏi 2: Bỏ `trigger_rule` của `ket_thuc` đi thì chuyện gì xảy ra?

Kết luận: `ket_thuc` bị skipped. Mặc định `ALL_SUCCESS` cần mọi task trước success; một nhánh
bị skipped thì skipped lan xuống. Sau branch phải dùng `NONE_FAILED_MIN_ONE_SUCCESS`.
"""
import random
from datetime import datetime

from airflow.sdk import Param, TriggerRule, dag, task


@dag(
    dag_id="taskflow_xcom_params_branching",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["taskflow"],
    params={
        "so_dong": Param(10, type="integer", minimum=1, description="So phan tu ngau nhien can tao"),
        "che_do": Param("nhanh", type="string", enum=["nhanh", "day_du"], description="Loai bao cao"),
    },
    doc_md=__doc__,
)
def taskflow_xcom_params_branching():

    @task
    def tao_du_lieu(params=None):  # khai báo `params` -> Airflow tự truyền params của lần chạy
        so_dong = params["so_dong"]
        du_lieu = [random.randint(1, 100) for _ in range(so_dong)]
        print(f"Tao {so_dong} so: {du_lieu}")
        return du_lieu  # -> XCom

    @task
    def thong_ke(du_lieu):  # du_lieu được kéo về từ XCom của tao_du_lieu
        tong = sum(du_lieu)
        return {"tong": tong, "trung_binh": round(tong / len(du_lieu), 2)}

    @task.branch
    def chon_bao_cao(params=None):
        if params["che_do"] == "nhanh":
            return "bao_cao_nhanh"  # trả về task_id của nhánh sẽ chạy
        return "bao_cao_day_du"

    @task
    def bao_cao_nhanh(kq):
        print(f"[NHANH] Tong = {kq['tong']}")

    @task
    def bao_cao_day_du(kq):
        print(f"[DAY DU] Tong = {kq['tong']}, Trung binh = {kq['trung_binh']}")

    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)  # thử xóa dòng này
    def ket_thuc():
        print("Xong")

    kq = thong_ke(tao_du_lieu())  # truyền dữ liệu = tạo luôn thứ tự chạy
    nhanh = bao_cao_nhanh(kq)
    day_du = bao_cao_day_du(kq)
    kq >> chon_bao_cao() >> [nhanh, day_du] >> ket_thuc()


taskflow_xcom_params_branching()
