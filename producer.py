"""
CDC producer: scans emp_cdc in source Postgres (5432), publishes to Kafka.
Keeps last processed action_id in a local file to avoid re-sending.
"""
import os
import psycopg2
from typing import Optional, List, Tuple
from confluent_kafka import Producer
from confluent_kafka.serialization import StringSerializer
from employee import Employee
import json

employee_topic_name = "bf_employee_cdc"
OFFSET_FILE = "./_emp_cdc.offset"

class cdcProducer(Producer):
    def __init__(self, host="localhost", port="29092"):
        super().__init__({"bootstrap.servers": f"{host}:{port}", "acks": "all"})
        self.encoder = StringSerializer("utf-8")

    def _read_offset(self) -> int:
        if not os.path.exists(OFFSET_FILE):
            return 0
        try:
            with open(OFFSET_FILE, "r") as f:
                return int(f.read().strip() or "0")
        except Exception:
            return 0

    def _write_offset(self, last_id: int) -> None:
        with open(OFFSET_FILE, "w") as f:
            f.write(str(last_id))

    def fetch_cdc_batch(self, after_action_id: int, limit: int = 100) -> List[Tuple]:
        conn = psycopg2.connect(
            host="localhost", port="5432",
            database="postgres", user="postgres", password="123"
        )
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute("""
            SELECT action_id, emp_id, first_name, last_name, dob, city, salary, action
            FROM emp_cdc
            WHERE action_id > %s
            ORDER BY action_id ASC
            LIMIT %s
        """, (after_action_id, limit))
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return rows

    def run_once(self) -> int:
        last = self._read_offset()
        rows = self.fetch_cdc_batch(last)
        if not rows:
            return last
        for row in rows:
            e = Employee.from_line(row)  # action_id..action
            key = self.encoder(str(e.emp_id))
            val = self.encoder(e.to_json())
            self.produce(topic=employee_topic_name, key=key, value=val)
        self.flush()
        self._write_offset(rows[-1][0])  # last action_id
        return rows[-1][0]

if __name__ == "__main__":
    p = cdcProducer()
    # simple poll loop
    import time
    while True:
        p.run_once()
        time.sleep(1)
