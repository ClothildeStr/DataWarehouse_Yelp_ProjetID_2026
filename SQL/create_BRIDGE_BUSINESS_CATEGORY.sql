CREATE TABLE BRIDGE_BUSINESS_CATEGORY (
    business_id   VARCHAR2(100) NOT NULL,
    category_id   NUMBER NOT NULL,
    
    CONSTRAINT PK_BRIDGE_BUSINESS_CATEGORY 
        PRIMARY KEY (business_id, category_id),

    CONSTRAINT FK_BRIDGE_CATEGORY 
        FOREIGN KEY (category_id)
        REFERENCES DIM_CATEGORY (category_id),

    CONSTRAINT FK_BRIDGE_BUSINESS 
        FOREIGN KEY (business_id)
        REFERENCES DIM_BUSINESS (business_id)
);
