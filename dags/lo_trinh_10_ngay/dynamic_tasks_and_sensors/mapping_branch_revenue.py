"""
# Dynamic Task Mapping: doanh thu theo chi nhánh

Mục đích: số chi nhánh gửi dữ liệu mỗi ngày không cố định. Dùng `.partial().expand()` để nhân task
`branch_revenue` thành N instance lúc runtime, chạy song song trên worker, rồi gom lại ở `total`.
Chi nhánh DN cố ý lỗi ở lần thử đầu để xem retry riêng từng instance.

Cách xem: trigger DAG, mở Grid (`branch_revenue [N]` → Map Index 0..N-1), và mở Flower (:5555)
trong 30 giây `time.sleep` để thấy các instance chạy cùng lúc.

Câu hỏi:
1. Số instance được quyết định lúc nào, bởi thành phần nào? Khác gì viết vòng `for` ngay trong file DAG?
2. Các instance có chạy song song thật không?
3. DN lỗi thì những gì bị chạy lại? `up_for_retry` nghĩa là gì?
4. Vì sao `total` phải chờ, và mapping nhanh hơn một task vòng `for` bao nhiêu?
5. Nếu đổi `retries=1` thành `retries=0` thì sao?

Kết luận (lần chạy 06/12 lúc 18:23, 7 chi nhánh, DN ở map_index 0):
1. Lúc runtime: `list_branches` trả danh sách qua XCom, scheduler tạo N task instance (map_index 0..N-1).
   Vòng `for` trong file thì số task bị chốt lúc dag-processor parse file, khi chưa biết hôm nay có
   bao nhiêu chi nhánh.
2. Có: 7 instance cùng bắt đầu 18:23:05–06 và cùng xong 18:23:36 (worker có 16 slot ≥ 7).
   Mỗi instance là một phiếu giao việc riêng qua Redis.
3. Chỉ DN: lần thử 1 lỗi lúc 18:23:36 → `up_for_retry` (lỗi nhưng còn lượt thử, chờ `retry_delay` 10 giây)
   → lần thử 2 chạy 18:23:47, success 18:24:17. 6 chi nhánh còn lại giữ kết quả, không chạy lại.
   Mỗi instance có trạng thái, log và `try_number` riêng.
4. `total` cần kết quả của đủ 7 instance; trigger rule mặc định `all_success` nên chờ DN xanh mới chạy
   (18:24:18). Cả DAG ~74 giây. Một task vòng `for` tuần tự sẽ mất 7 × 30 = 210 giây, và DN lỗi thì
   phải chạy lại cả 7.
5. (Dự đoán, chưa chạy thử) DN `failed` ngay, `total` thành `upstream_failed`.
- Danh sách truyền vào `.expand()` đi qua XCom → chỉ truyền tên/đường dẫn, không truyền dữ liệu.
  Mỗi lần map tối đa `max_map_length` = 1024 instance.
"""
import random
import time
from datetime import datetime, timedelta

from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="mapping_branch_revenue",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    tags=["dynamic_tasks"],
    doc_md=__doc__,
)
def mapping_branch_revenue():

    @task
    def list_branches() -> list[str]:
        # (1) Chạy lúc RUNTIME: mỗi lần trigger ra một danh sách khác nhau
        others = ["HN", "HCM", "CT", "HP", "NT", "HUE", "VT"]
        today = ["DN"] + random.sample(others, k=random.randint(2, 7))
        print(f"Hom nay {len(today)} chi nhanh gui du lieu: {today}")
        return today  # (2) chỉ trả về TÊN chi nhánh (nhỏ) -> đi qua XCom

    @task(retries=1, retry_delay=timedelta(seconds=10))
    def branch_revenue(branch: str, exchange_rate: float) -> dict:
        time.sleep(30)  # (3) giả lập việc nặng -> kịp mở Flower xem chạy song song
        ti = get_current_context()["ti"]
        if branch == "DN" and ti.try_number == 1:
            # (4) chỉ instance DN lỗi ở lần thử đầu -> xem retry riêng lẻ
            raise ValueError("File cua Da Nang loi dinh dang (gia lap)")
        revenue = random.randint(100, 500) * exchange_rate
        print(f"{branch}: {revenue:,.0f} VND")
        return {"branch": branch, "revenue": revenue}

    @task
    def total(results) -> float:
        # (5) gom kết quả của TẤT CẢ instance lại (fan-in)
        rows = list(results)
        s = sum(r["revenue"] for r in rows)
        print(f"Tong {len(rows)} chi nhanh: {s:,.0f} VND")
        return s

    # (6) partial = tham số giống nhau cho mọi instance
    #     expand  = tham số "nhân bản": mỗi phần tử của list -> 1 instance
    revenues = branch_revenue.partial(exchange_rate=25_000).expand(branch=list_branches())
    total(revenues)


mapping_branch_revenue()        