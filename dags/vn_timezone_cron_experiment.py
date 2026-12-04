"""
# Lịch cron theo giờ Việt Nam

Mục đích: đặt lịch `0 1 * * *` theo `Asia/Ho_Chi_Minh` và xem Airflow lưu, hiển thị giờ ra sao.

Câu hỏi 0: Viết cron (5 ô: phút giờ ngày tháng thứ) và chọn tz của start_date cho các yêu cầu:
07:00 mỗi ngày giờ VN; phút 30 mỗi giờ; 08:00 thứ Hai giờ VN; 06:00 ngày 1 hằng tháng giờ UTC.

Kết luận:
- 07:00 mỗi ngày giờ VN: `0 7 * * *`, tz `Asia/Ho_Chi_Minh`.
- Phút 30 mỗi giờ: `30 * * * *`, tz nào cũng được (VN lệch UTC tròn 7 giờ nên phút không đổi).
- 08:00 thứ Hai giờ VN: `0 8 * * 1`, tz `Asia/Ho_Chi_Minh` (0 = Chủ nhật, 1 = thứ Hai).
- 06:00 ngày 1 hằng tháng giờ UTC: `0 6 1 * *`, tz `UTC` (= 13:00 giờ VN).
- Cron được tính theo tz của start_date. Đặt tz theo giờ nghiệp vụ để cron viết đúng như lời yêu cầu;
  nếu tự quy đổi sang UTC thì phải trừ 7 giờ, có khi lùi sang hôm trước và đổi cả ô "thứ"
  (01:00 thứ Hai giờ VN = `0 18 * * 0` theo UTC).

Câu hỏi 1: start_date = 01/12 00:00 giờ VN, catchup=True, bật DAG lúc 16:38 ngày 04/12 (giờ VN).
Có bao nhiêu run được tạo ngay? Run gần nhất có logical_date bao nhiêu (UTC) và chạy lúc mấy giờ VN?

Kết luận: 4 run (mốc 01:00 VN các ngày 01, 02, 03, 04/12), cả 4 chạy cùng lúc 16:40 VN vì đều là mốc đã qua.
- Run gần nhất: logical_date = 2026-12-03 18:00 UTC = 04/12 01:00 giờ VN.
- Cron được tính theo tz của start_date (01:00 VN), nhưng Airflow lưu và in mọi giờ bằng UTC (18:00 hôm trước).
- interval start = end = logical_date, run_after cũng bằng mốc đó (timetable mặc định của Airflow 3).

Câu hỏi 2: Grid trên UI (GMT+7) và log (UTC) có khớp nhau không?

Kết luận: Cùng một thời điểm, chỉ khác cách viết: UI hiện 04/12 01:00 (GMT+7), log ghi 03/12 18:00 UTC.
- Bẫy: run_id `scheduled__2026-12-03T18:00:00+00:00` mang ngày 03 (UTC) dù run thuộc sáng 04/12 giờ VN.
  Không đọc ngày nghiệp vụ từ run_id hay từ giờ UTC; cần ngày VN thì tự đổi bằng `.in_timezone("Asia/Ho_Chi_Minh")`.
- DAG ở version v2 nhưng 4 run chạy ở v1: sửa docstring sau khi chạy làm file đổi, sinh version mới.

Câu hỏi 3: Nếu thay schedule bằng
`CronTriggerTimetable("0 1 * * *", timezone="Asia/Ho_Chi_Minh", interval=timedelta(days=1))`
thì kết quả khác gì, và khi nào nên dùng interval?

Kết luận (theo doc trang Timetables, chưa chạy thử):
- Giờ chạy không đổi (04/12 01:00 VN). Interval kết thúc đúng lúc chạy và lùi về trước 1 ngày:
  03/12 01:00 -> 04/12 01:00 VN. logical_date = data_interval_start nên lùi về 03/12 01:00 VN.
  Mốc trong run_id lấy theo run_after nên không đổi.
- Bẫy: interval luôn kết thúc đúng giờ chạy, nên chạy 01:00 thì khoảng là 01:00 -> 01:00,
  không phải trọn ngày 00:00 -> 24:00. Chạy trễ để chờ dữ liệu thì tự tính ngày trong code:
  `logical_date.in_timezone("Asia/Ho_Chi_Minh").subtract(days=1).to_date_string()`.
- Nên dùng interval khi lúc chạy cũng là lúc khoảng dữ liệu kết thúc (mỗi giờ xử lý giờ vừa qua,
  00:00 xử lý ngày vừa qua, hay cửa sổ đặc biệt như thứ Hai 09:00 -> thứ Sáu 18:00).
  Khi đó đưa thẳng data_interval_start/end vào SQL `>= start AND < end`, backfill tự chia đúng khoảng.
- Việc theo giờ đồng hồ (gửi báo cáo, dọn dẹp) thì để mặc định, không cần interval.
- Đổi timetable trên DAG đã có run có thể mất một run (doc: trigger -> data-interval bỏ qua 1 run).
  Thử nghiệm thì tạo dag_id mới.
"""
import pendulum

from airflow.sdk import dag, task

VN = "Asia/Ho_Chi_Minh"


@dag(
    dag_id="vn_timezone_cron_experiment",
    schedule="0 1 * * *",                                    # 01:00 mỗi ngày, theo tz của start_date
    start_date=pendulum.datetime(2026, 12, 1, tz=VN),        # 01/12 00:00 giờ VN
    catchup=True,
    tags=["lich"],
    doc_md=__doc__,
)
def vn_timezone_cron_experiment():

    @task
    def in_thoi_gian(dag_run=None, logical_date=None,
                     data_interval_start=None, data_interval_end=None):
        bay_gio = pendulum.now("UTC")
        print("run_id              :", dag_run.run_id)
        print("logical_date (UTC)  :", logical_date)
        print("logical_date (VN)   :", logical_date.in_timezone(VN) if logical_date else None)
        print("data_interval_start :", data_interval_start)
        print("data_interval_end   :", data_interval_end)
        print("run_after (UTC)     :", dag_run.run_after)
        print("gio chay that (UTC) :", bay_gio)
        print("gio chay that (VN)  :", bay_gio.in_timezone(VN))

    in_thoi_gian()


vn_timezone_cron_experiment()
