
--v2
INSERT INTO FACT_ACTIVITY2 (
    TIME_ID,
    BUSINESS_ID,
    USER_ID,
    NB_REVIEWS,
    NB_TIPS,
    NB_FACTS,
    STARS_GIVEN,
    INSERT_TS,
    SOURCE_SYSTEM
)
SELECT
    t.time_id,
    tmp.business_id,
    tmp.user_id,
    SUM(CASE WHEN tmp.source = 'review' THEN 1 ELSE 0 END) AS nb_reviews,
    SUM(CASE WHEN tmp.source = 'tip' THEN 1 ELSE 0 END) AS nb_tips,
    COUNT(*) AS nb_facts,
    MAX(tmp.STARS_GIVEN) AS stars_given,
    SYSTIMESTAMP AS insert_ts,
    'TMP' AS source_system
FROM TMP tmp
JOIN DIM_TIME t ON tmp.date_event = t.date_value
WHERE tmp.SOURCE = 'review' OR tmp.SOURCE = 'tip'
GROUP BY t.time_id, tmp.business_id, tmp.user_id;


