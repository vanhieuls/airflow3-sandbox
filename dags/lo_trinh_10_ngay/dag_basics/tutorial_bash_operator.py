"""
# Tutorial Airflow 101

Mục đích: làm lại tutorial chính thức theo cách viết truyền thống (`DAG`, `BashOperator`,
`default_args`, template Jinja).
https://airflow.apache.org/docs/apache-airflow/stable/tutorial/fundamentals.html

Câu hỏi 1: Operator là gì?

Kết luận: Operator là khuôn cho một loại việc (`BashOperator` chạy lệnh shell, `PythonOperator`
gọi hàm Python...). Task là một lần dùng khuôn đó trong DAG, có `task_id` riêng.
`@task` của TaskFlow bên dưới cũng là một operator (`_PythonDecoratedOperator`).
Có thể hiểu Operator là class còn task là một instance của class đó.

Câu hỏi 2: Nên viết theo cách cũ như tutorial hay theo TaskFlow?

Kết luận: Cả hai đều dùng được và thường trộn chung. Logic Python tự viết và cần truyền dữ liệu
thì dùng `@task`; việc đã có operator làm sẵn (bash, SQL, dbt...) thì dùng operator.

"""
import textwrap
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    "tutorial_bash_operator",
    default_args={
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="Tutorial Airflow 101 - BashOperator, default_args, Jinja",
    schedule=timedelta(days=1),
    start_date=datetime(2026, 11, 1),
    catchup=False,
    tags=["tutorial"],
    doc_md=__doc__,
) as dag:
    t1 = BashOperator(
        task_id="print_date",
        bash_command="date",
    )

    t2 = BashOperator(
        task_id="sleep",
        bash_command="sleep 5",
        retries=3,  # truyền thẳng vào task -> ưu tiên hơn default_args
    )

    templated_command = textwrap.dedent(
        """
        {% for i in range(5) %}
            echo "{{ ds }}"
            echo "{{ macros.ds_add(ds, 7) }}"
        {% endfor %}
        """
    )
    t3 = BashOperator(
        task_id="templated",
        bash_command=templated_command,
    )

    t1 >> [t2, t3]
