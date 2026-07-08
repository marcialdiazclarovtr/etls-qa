-- @QUERY: andes_origen
WITH CUST_MARCA AS (
    SELECT DISTINCT OU_NUM_1
    FROM SIEBEL.S_ORG_EXT
    WHERE BU_ID = 'A0-R9NH'
    AND ACCNT_TYPE_CD = 'Servicio'
)
SELECT DISTINCT A.OU_NUM_1 AS CUST_RUT
FROM SIEBEL.S_ORG_EXT A
JOIN CUST_MARCA D ON A.OU_NUM_1 = D.OU_NUM_1
WHERE A.OU_NUM_1 IS NOT NULL
AND A.ACCNT_TYPE_CD = 'Cliente'

-- @QUERY: amdocs_origen
SELECT /*+ PARALLEL(4) */ DISTINCT 
    TO_CHAR(IMP.IDENTIFICATION_NUMBER) AS RUT
FROM tbap_item a
LEFT OUTER JOIN TBCUSTOMER_IMPL imp
    ON imp.customer_id = a.CUSTOMER_ID AND imp.type_of_id = 'RUT'
WHERE a.service_type = 'WLSM'
  AND a.state != 'CA'
  AND a.service_id IS NOT NULL
  AND a.end_date > SYSDATE
  AND a.main_item_id IN (
      SELECT /*+ RULE */ ap_id
      FROM tborder_action tbo
      WHERE action_type IN ('PR', 'CH', 'PI', 'CW', 'CE', 'CL', 'PI')
        AND status = 'DO'
        AND SALES_CHANNEL IN ('CAC', 'CC', 'IV', 'D', 'DD', 'MS')
        AND (
             (tbo.ctdb_cre_datetime >= SYSDATE - (72/24) AND tbo.ctdb_cre_datetime <= SYSDATE)
          OR (tbo.ctdb_UPD_datetime >= SYSDATE - (72/24) AND tbo.ctdb_UPD_datetime <= SYSDATE)
          OR (action_type = 'PI' AND (
              (tbo.ctdb_cre_datetime >= SYSDATE - 1 - (72/24) AND tbo.ctdb_cre_datetime <= SYSDATE - 1)
           OR (tbo.ctdb_UPD_datetime >= SYSDATE - 1 - (72/24) AND tbo.ctdb_UPD_datetime <= SYSDATE - 1)
          ))
        )
  )
  AND IMP.IDENTIFICATION_NUMBER IS NOT NULL

-- @QUERY: amdocs_origen_2
SELECT /*+ PARALLEL(4) */ DISTINCT 
    TO_CHAR(IMP.IDENTIFICATION_NUMBER) AS RUT
FROM tbap_item a
LEFT OUTER JOIN TBCUSTOMER_IMPL imp
    ON imp.customer_id = a.CUSTOMER_ID AND imp.type_of_id = 'RUT'
WHERE a.service_type = 'WLSM'
  AND a.state != 'CA'
  AND a.service_id IS NOT NULL
  AND a.end_date > SYSDATE
  AND a.main_item_id IN (
      SELECT /*+ RULE */ ap_id
      FROM tborder_action tbo
      WHERE action_type IN ('PR', 'CH', 'PI', 'CW', 'CE', 'CL', 'PI')
        AND status = 'DO'
        AND SALES_CHANNEL IN ('CAC', 'CC', 'IV', 'D', 'DD', 'MS')
        AND (
             (tbo.ctdb_cre_datetime >= SYSDATE - (72/24) AND tbo.ctdb_cre_datetime <= SYSDATE)
          OR (tbo.ctdb_UPD_datetime >= SYSDATE - (72/24) AND tbo.ctdb_UPD_datetime <= SYSDATE)
          OR (action_type = 'PI' AND (
              (tbo.ctdb_cre_datetime >= SYSDATE - 1 - (72/24) AND tbo.ctdb_cre_datetime <= SYSDATE - 1)
           OR (tbo.ctdb_UPD_datetime >= SYSDATE - 1 - (72/24) AND tbo.ctdb_UPD_datetime <= SYSDATE - 1)
          ))
        )
  )
  AND IMP.IDENTIFICATION_NUMBER IS NOT NULL

-- @QUERY: destino_customer
SELECT CUST_ID
FROM CUSTOMER
WHERE CUST_ID IN ({ruts})

-- @QUERY: destino_f_product
SELECT CUST_ID FROM F_PRODUCT WHERE CUST_ID IN ({ruts})

-- @QUERY: destino_customer_2
SELECT CUST_ID
FROM CUSTOMER
WHERE CUST_ID IN ({ruts})

-- @QUERY: destino_f_product_2
SELECT CUST_ID FROM F_PRODUCT WHERE CUST_ID IN ({ruts})