DELETE FROM employees;
DELETE FROM emp_cdc;

-- INSERT
INSERT INTO employees (first_name, last_name, dob, city, salary)
VALUES ('Ada', 'Lovelace', '2000-12-10', 'London', 150000),
    ('Alan', 'Turing', '1998-06-23', 'Manchester', 175000),
    ('Grace', 'Hopper', '1995-12-09', 'New York', 165000),
    ('Katherine', 'Johnson', '1997-08-26', 'Washington', 155000);

SELECT * FROM emp_cdc;
SELECT * FROM employees;

-- UPDATE
UPDATE employees
   SET city='Oxford', salary=155000
 WHERE emp_id=1;

-- DLQ
INSERT INTO employees(first_name,last_name,dob,city,salary)
VALUES ('Bob','Smith','1999-05-05','LA',-5000);
INSERT INTO employees(first_name,last_name,dob,city,salary)
VALUES ('Alice','Moon','2090-02-01','NY',100000);

-- DELETE
DELETE FROM employees WHERE emp_id=1;
DELETE FROM employees;

