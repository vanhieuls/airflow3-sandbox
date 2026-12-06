"""
# logical_date, data interval và giờ chạy thật

Mục đích: in ra các mốc thời gian Airflow gắn cho từng run (scheduled và trigger tay)
để thấy logical_date, data_interval, run_after và giờ chạy thật khác nhau ra sao.
Mọi giờ trong log là UTC.

Câu hỏi 1: DAG `@daily`, start_date 30/11 (UTC), catchup=True, bật lúc 05:10 UTC ngày 03/12.
Vì sao giờ chạy thật khác logical_date? Run nào là run đầu tiên có giờ chạy thật trùng đúng mốc 00:00?

Kết luận:
- Ở mọi run: logical_date = data_interval_start = data_interval_end = run_after = mốc lịch (00:00).
  Đây là timetable mặc định của Airflow 3 (CronTriggerTimetable, interval dài 0).
- 4 run 30/11 -> 03/12 đều là mốc đã qua lúc bật DAG, catchup tạo cả 4 và chạy cùng lúc 05:10 ngày 03/12.
- Run 04/12 có mốc 00:00 nhưng sandbox tắt lúc đó; scheduler bật lại lúc 07:33 thì chạy ngay (07:33:50).
- Chưa run nào trùng đúng 00:00. Run chỉ chạy đúng mốc khi lúc đó scheduler và worker đang chạy.
- logical_date là tên của mốc, giờ chạy thật là chuyện khác. Run lỡ mốc không mất, bật lại là chạy bù.

Câu hỏi 2: Trigger tay 2 lần: lần 1 để mặc định (Inferred from Logical Date and Timetable),
lần 2 chọn Specify Manually với interval 01/12 00:00 -> 02/12 00:00.
run_type, logical_date và interval khác nhau ở đâu? Lần 2 interval có còn bằng logical_date không?

Kết luận:
- Cả hai đều `run_type = MANUAL`. logical_date = giờ có sẵn trong form lúc mở hộp thoại,
  run_after = lúc bấm Trigger (lệch vài chục giây).
- Lần 1: interval start = end = logical_date (timetable tự suy ra).
- Lần 2: interval là giá trị tự nhập, không còn bằng logical_date (cách nhau 3 ngày).
  Doc cảnh báo đúng điều này: run trigger tay đừng mặc định interval khớp với logical_date.
- Bẫy 1: form nhập theo giờ UI đang hiển thị (GMT+7). Nhập 01/12 00:00 -> 02/12 00:00
  thì log ghi 30/11 17:00 -> 01/12 17:00 UTC (trọn ngày 01/12 giờ VN).
- Bẫy 2: lần 2 muốn xử lý ngày 01/12 nhưng task vẫn in `ngay du lieu: 2026-12-03`
  vì code tính từ logical_date. Phải chọn một nguồn duy nhất cho ngày dữ liệu.

Tóm lại:
- Mốc của run quyết định ngày dữ liệu; giờ chạy thật (now()) không dùng để tính ngày.
- Airflow 3 không tự cho "ngày dữ liệu", mình tự quy ước trong code (ở đây: mốc - 1 ngày).
"""
from datetime import datetime, timedelta, timezone

import pendulum

from airflow.sdk import dag, task


@dag(
    dag_id="schedule_logical_date",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 11, 30, tz="UTC"),
    catchup=True,
    tags=["schedule"],
    doc_md=__doc__,
)
def schedule_logical_date():

    @task
    def in_thoi_gian(dag_run=None, logical_date=None, data_interval_start=None, data_interval_end=None):
        bay_gio = datetime.now(timezone.utc)
        print("run_id              :", dag_run.run_id)
        print("run_type            :", dag_run.run_type)        # scheduled hay manual
        print("logical_date        :", logical_date)
        print("data_interval_start :", data_interval_start)
        print("data_interval_end   :", data_interval_end)
        print("run_after           :", getattr(dag_run, "run_after", "?"))  # sớm nhất được chạy lúc nào
        print("gio chay that       :", bay_gio)

        # Airflow 3 không tự cho "ngày dữ liệu" -> mình tự quy định: xử lý ngày hôm trước
        if logical_date:
            print("ngay du lieu        :", (logical_date - timedelta(days=1)).date())
        else:
            print("ngay du lieu        : logical_date la None")

    in_thoi_gian()


schedule_logical_date()
