import json
import psycopg2
from confluent_kafka import Consumer, Producer
from datetime import date
from employee import Employee
from producer import employee_topic_name

DLQ_TOPIC = "bf_employee_cdc_dlq"


class cdcConsumer(Consumer):
    def __init__(self, group_id="cdc_group"):
        super().__init__({
            "bootstrap.servers": "localhost:29092",
            "group.id": group_id,
            "enable.auto.commit": True,
            "auto.offset.reset": "earliest",
        })
        self._running = True
        self.dlq_producer = Producer({"bootstrap.servers": "localhost:29092"})

    def get_pg_conn(self, port):
        return psycopg2.connect(
            host="localhost", port=port,
            database="postgres", user="postgres", password="123"
        )

    # Validation and DLQ handling
    def validate_record(self, e: Employee) -> str | None:
        if e.salary is not None and e.salary < 0:
            return f"Invalid salary {e.salary} < 0"
        try:
            dob_date = date.fromisoformat(str(e.emp_dob))
            if dob_date > date.today():
                return f"Future date of birth {dob_date}"
        except Exception:
            return f"Invalid DOB format {e.emp_dob}"
        return None

    def send_to_dlq(self, msg, error):
        payload = json.loads(msg.value())
        payload["error_msg"] = error

        # publish to DLQ topic
        self.dlq_producer.produce(DLQ_TOPIC,
                                  key=str(payload.get("emp_id", "")),
                                  value=json.dumps(payload))
        self.dlq_producer.flush()

        # log into DLQ table
        conn = self.get_pg_conn("5433")
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO employees_dlq(emp_id, first_name, last_name, dob, city, salary, action, error_msg)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
        """, (
            payload.get("emp_id"), payload.get("emp_FN"), payload.get("emp_LN"),
            payload.get("emp_dob"), payload.get("emp_city"), payload.get("salary"),
            payload.get("action"), error
        ))
        cur.close()
        conn.close()
        print(f"[DLQ] Error row logged for emp_id {payload.get('emp_id')}: {error}")

    # Core handler 
    def handle_message(self, msg):
        payload = json.loads(msg.value())
        payload.setdefault("salary", 0)
        e = Employee(payload.get("action_id"),payload.get("emp_id"),payload.get("emp_FN") or payload.get("first_name"),payload.get("emp_LN") or payload.get("last_name"),payload.get("emp_dob") or payload.get("dob"),payload.get("emp_city") or payload.get("city"),payload.get("salary"),payload.get("action"))
        conn = self.get_pg_conn("5433")
        conn.autocommit = True
        cur = conn.cursor()

        # DELETE handling 
        if e.action == "DELETE":
            if e.emp_id is None:
                cur.execute("DELETE FROM employees;")
            else:
                cur.execute("DELETE FROM employees WHERE emp_id = %s", (e.emp_id,))
            cur.execute("DELETE FROM employees_dlq WHERE emp_id = %s", (e.emp_id,))
            print(f"Deleted emp_id {e.emp_id} from employees and employees_dlq.")
            cur.close()
            conn.close()
            return

        # INSERT / UPDATE validation
        err = self.validate_record(e)
        if err:
            self.send_to_dlq(msg, err)
            cur.close()
            conn.close()
            return

        # Valid data path
        if e.action == "INSERT":
            cur.execute("""
                INSERT INTO employees(emp_id, first_name, last_name, dob, city, salary)
                VALUES (%s,%s,%s,%s,%s,%s)
                ON CONFLICT (emp_id) DO NOTHING
            """, (e.emp_id, e.emp_FN, e.emp_LN, e.emp_dob, e.emp_city, e.salary))

        elif e.action == "UPDATE":
            cur.execute("""
                UPDATE employees
                   SET first_name=%s, last_name=%s, dob=%s, city=%s, salary=%s
                 WHERE emp_id=%s
            """, (e.emp_FN, e.emp_LN, e.emp_dob, e.emp_city, e.salary, e.emp_id))
            # cleanup if fixed
            cur.execute("DELETE FROM employees_dlq WHERE emp_id = %s", (e.emp_id,))

        cur.close()
        conn.close()
        print(f"Synced {e.action} for ID {e.emp_id}: {e.emp_FN} {e.emp_LN}, salary={e.salary}")

    # Consumer loop
    def run(self):
        self.subscribe([employee_topic_name])
        print(f"Listening for messages on topic '{employee_topic_name}' ...")
        try:
            while self._running:
                msg = self.poll(1.0)
                if msg is None or msg.error():
                    continue
                self.handle_message(msg)
        finally:
            self.close()
            print("Consumer stopped.")


if __name__ == "__main__":
    cdcConsumer().run()
