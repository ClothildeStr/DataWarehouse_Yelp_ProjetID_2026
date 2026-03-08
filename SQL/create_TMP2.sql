CREATE TABLE TMP2 (
    tmp2_id      NUMBER GENERATED ALWAYS AS IDENTITY
                    START WITH 1
                    INCREMENT BY 1
                    PRIMARY KEY, -- clé primaire auto-incrément
    business_id VARCHAR2(100) NOT NULL,
    category_name VARCHAR2(100) NOT NULL
);