CREATE TABLE DIM_BUSINESS (
    business_id VARCHAR2(50) NOT NULL PRIMARY KEY,
    name VARCHAR2(255) NOT NULL,
    latitude NUMBER,
    longitude NUMBER,
    address VARCHAR2(255),
    city VARCHAR2(100),
    state VARCHAR2(100),
    postal_code VARCHAR2(10),
    star_avg NUMBER(3,2),
    nb_review NUMBER DEFAULT 0,
    opening NUMBER(1) CHECK (opening IN (0,1)),
    INSERT_TS TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
    SOURCE_SYSTEM VARCHAR2(30) NOT NULL
);