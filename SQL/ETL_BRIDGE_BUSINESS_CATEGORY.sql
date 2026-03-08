INSERT INTO BRIDGE_BUSINESS_CATEGORY (
    business_id,
    category_id 
)
SELECT 
    t.business_id,
    d.category_id
FROM TMP2 t
JOIN DIM_CATEGORY d
    ON d.category_name = t.category_name;