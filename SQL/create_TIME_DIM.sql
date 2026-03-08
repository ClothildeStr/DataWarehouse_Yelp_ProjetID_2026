CREATE TABLE DIM_TIME (
    time_id     NUMBER(8) PRIMARY KEY,     -- YYYYMMDD
    date_value  DATE NOT NULL,
    day_of_week NUMBER(1) NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    weekend     CHAR(1) NOT NULL CHECK (weekend IN ('Y', 'N')),
    week        NUMBER(2) NOT NULL CHECK (week BETWEEN 1 AND 53 ),
    month       NUMBER(2) NOT NULL CHECK (month BETWEEN 1 AND 12),
    quarter     NUMBER(1) NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    year        NUMBER(4) NOT NULL,
    INSERT_TS     TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
    SOURCE_SYSTEM VARCHAR2(30) NOT NULL
);

-- ilfaut que les dates doivent être continues