CREATE TABLE IF NOT EXISTS employees (
  emp_id     INT PRIMARY KEY,
  first_name VARCHAR(100),
  last_name  VARCHAR(100),
  dob        DATE,
  city       VARCHAR(100),
  salary     INT
);

CREATE TABLE IF NOT EXISTS employees_dlq (
  dlq_id     SERIAL PRIMARY KEY,
  emp_id     INT,
  first_name VARCHAR(100),
  last_name  VARCHAR(100),
  dob        DATE,
  city       VARCHAR(100),
  salary     INT,
  action     VARCHAR(20),
  error_msg  TEXT,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);