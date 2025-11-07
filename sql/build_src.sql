
-- Base table on source
CREATE TABLE IF NOT EXISTS employees (
  emp_id     SERIAL PRIMARY KEY,
  first_name VARCHAR(100),
  last_name  VARCHAR(100),
  dob        DATE,
  city       VARCHAR(100),
  salary     INT
);

-- CDC table (append-only)
CREATE TABLE IF NOT EXISTS emp_cdc (
  action_id  SERIAL PRIMARY KEY,
  emp_id     INT,
  first_name VARCHAR(100),
  last_name  VARCHAR(100),
  dob        DATE,
  city       VARCHAR(100),
  salary	 INT,
  action     VARCHAR(20)  -- 'INSERT' | 'UPDATE' | 'DELETE'
);

CREATE OR REPLACE FUNCTION fn_employees_cdc() RETURNS TRIGGER AS $$
BEGIN
  IF (TG_OP = 'INSERT') THEN
    INSERT INTO emp_cdc(emp_id, first_name, last_name, dob, city, salary, action)
    VALUES (NEW.emp_id, NEW.first_name, NEW.last_name, NEW.dob, NEW.city, NEW.salary, 'INSERT');
    RETURN NEW;
  ELSIF (TG_OP = 'UPDATE') THEN
    INSERT INTO emp_cdc(emp_id, first_name, last_name, dob, city, salary, action)
    VALUES (NEW.emp_id, NEW.first_name, NEW.last_name, NEW.dob, NEW.city, NEW.salary, 'UPDATE');
    RETURN NEW;
  ELSIF (TG_OP = 'DELETE') THEN
    INSERT INTO emp_cdc(emp_id, first_name, last_name, dob, city, salary, action)
    VALUES (OLD.emp_id, OLD.first_name, OLD.last_name, OLD.dob, OLD.city, OLD.salary, 'DELETE');
    RETURN OLD;
  END IF;
  RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION fn_reset_emp_seq() RETURNS TRIGGER AS $$
DECLARE
    remaining int;
BEGIN
    SELECT COUNT(*) INTO remaining FROM employees;
    IF remaining = 0 THEN
        PERFORM setval(pg_get_serial_sequence('employees', 'emp_id'), 1, false);
    END IF;
    RETURN OLD;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_reset_emp_seq ON employees;
CREATE TRIGGER trg_reset_emp_seq
AFTER DELETE ON employees
FOR EACH STATEMENT EXECUTE FUNCTION fn_reset_emp_seq();

DROP TRIGGER IF EXISTS trg_employees_cdc ON employees;
CREATE TRIGGER trg_employees_cdc
AFTER INSERT OR UPDATE OR DELETE ON employees
FOR EACH ROW EXECUTE FUNCTION fn_employees_cdc();