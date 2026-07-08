from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from dotenv import load_dotenv
import requests
import os
from datetime import datetime, timezone
from urllib.parse import quote

import oracledb
import pandas as pd

# Inicializar Oracle Instant Client (modo thick)
oracledb.init_oracle_client(lib_dir=r"C:\oracle\instantclient_23_0")

# Cargar variables de entorno desde el archivo .env
load_dotenv()

app = FastAPI()

# CORS: permitir al frontend (React) llamar al backend
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# La URL de Airflow viene del .env, NO se escribe directo en el código
AIRFLOW_URL = os.getenv("AIRFLOW_URL")

AIRFLOW_USERNAME = os.getenv("AIRFLOW_USERNAME")
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PASSWORD")

# Configuración de bases de datos
DB_CONFIG = {
    'SBL_QA': {
        'user': os.getenv("SBL_QA_USER"),
        'password': os.getenv("SBL_QA_PASSWORD"),
        'dsn': os.getenv("SBL_QA_DSN")
    },
    'OMS_QA': {
        'user': os.getenv("OMS_QA_USER"),
        'password': os.getenv("OMS_QA_PASSWORD"),
        'dsn': os.getenv("OMS_QA_DSN")
    },
    'OMS_QA_2': {
        'user': os.getenv("OMS_QA_USER_2"),
        'password': os.getenv("OMS_QA_PASSWORD_2"),
        'dsn': os.getenv("OMS_QA_DSN_2")
    },
    'ODS': {
        'user': os.getenv("ODS_USER"),
        'password': os.getenv("ODS_PASSWORD"),
        'dsn': os.getenv("ODS_DSN")
    },
    'ODS_2': {
        'user': os.getenv("ODS_USER_2"),
        'password': os.getenv("ODS_PASSWORD_2"),
        'dsn': os.getenv("ODS_DSN_2")
    }
}


def cargar_queries(path):
    """Lee un archivo .sql con marcadores '-- @QUERY: nombre' y devuelve un dict."""
    with open(path, 'r', encoding='utf-8') as f:
        contenido = f.read()

    queries = {}
    bloques = contenido.split('-- @QUERY:')
    for bloque in bloques[1:]:
        lineas = bloque.strip().split('\n', 1)
        nombre = lineas[0].strip()
        sql = lineas[1].strip() if len(lineas) > 1 else ''
        sql = sql.rstrip(';').strip()
        queries[nombre] = sql
    return queries

def normalizar_rut_db(rut_str):
    """Quita guiones y el último carácter (dígito verificador) del RUT."""
    return str(rut_str).replace('-', '')[:-1]

# Cargar queries al iniciar el backend
QUERIES_PATH = os.path.join(os.path.dirname(__file__), 'querys.sql')
QUERIES = cargar_queries(QUERIES_PATH)
print(f"Queries cargadas: {list(QUERIES.keys())}")


def conectar_oracle(config_name):
    """Conecta a una base Oracle según el nombre de configuración."""
    config = DB_CONFIG[config_name]
    return oracledb.connect(
        user=config['user'],
        password=config['password'],
        dsn=config['dsn']
    )

def obtener_token_airflow():
    """Obtiene un JWT token usando las credenciales del .env"""
    response = requests.post(
        f"{AIRFLOW_URL}/auth/token",
        json={
            "username": AIRFLOW_USERNAME,
            "password": AIRFLOW_PASSWORD
        },
        headers={"Content-Type": "application/json"},
        timeout=10
    )
    if not response.ok:
        raise HTTPException(
            status_code=response.status_code,
            detail=f"Error obteniendo token: {response.text}"
        )
    return response.json()["access_token"]

# Modelo: lo que debe enviar el frontend
class LoginRequest(BaseModel):
    username: str
    password: str


# Endpoint para correr el backend
@app.get("/")
async def root():
    return {"message": "Backend en ejecución"}


# Endpoint para obtener el JWT
@app.post("/auth/token")
async def get_airflow_token(credentials: LoginRequest):
    """
    Recibe credenciales del frontend y obtiene un JWT de Airflow.
    """
    try:
        url_completa = f"{AIRFLOW_URL}/auth/token"
        print(f"Llamando a: '{url_completa}'")
        print(f"Body: {credentials.dict()}")

        response = requests.post(
            url_completa,
            json={
                "username": credentials.username,
                "password": credentials.password
            },
            headers={"Content-Type": "application/json"},
            timeout=10
        )

        print(f"Status: {response.status_code}")
        print(f"Response: {response.text}")

        if not response.ok:
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Airflow rechazó las credenciales: {response.text}"
            )

        return response.json()

    except requests.exceptions.ConnectionError:
        raise HTTPException(
            status_code=503,
            detail="No se pudo conectar con Airflow"
        )
    except requests.exceptions.Timeout:
        raise HTTPException(
            status_code=504,
            detail="Timeout conectando con Airflow"
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    
@app.post("/trigger/{dag_id}")
async def trigger_dag(dag_id: str):
    """
    Dispara una ejecución de un DAG en Airflow.
    """
    try:
        # 1. Obtener token
        token = obtener_token_airflow()

        # 2. Disparar el DAG
        url_trigger = f"{AIRFLOW_URL}/api/v2/dags/{dag_id}/dagRuns"
        logical_date = datetime.now(timezone.utc).isoformat()

        print(f"Trigger DAG: {dag_id}")
        print(f"URL: {url_trigger}")

        response = requests.post(
            url_trigger,
            json={
                "logical_date": logical_date,
                "conf": {}
            },
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json"
            },
            timeout=10
        )

        print(f"Status: {response.status_code}")
        print(f"Response: {response.text}")

        if not response.ok:
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Error al disparar DAG: {response.text}"
            )

        return response.json()

    except requests.exceptions.ConnectionError:
        raise HTTPException(status_code=503, detail="No se pudo conectar con Airflow")
    except requests.exceptions.Timeout:
        raise HTTPException(status_code=504, detail="Timeout conectando con Airflow")
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    
@app.get("/tasks/{dag_id}/{dag_run_id}")
async def get_task_instances(dag_id: str, dag_run_id: str):
    """
    Lista las task instances de un DAG run con su estado.
    """
    try:
        token = obtener_token_airflow()

        dag_run_id_encoded = quote(dag_run_id, safe='')
        url = f"{AIRFLOW_URL}/api/v2/dags/{dag_id}/dagRuns/{dag_run_id_encoded}/taskInstances"

        print(f"Llamando a Airflow: {url}")

        response = requests.get(
            url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=10
        )

        print(f"Status: {response.status_code}")

        if not response.ok:
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Error al obtener tasks: {response.text}"
            )

        return response.json()

    except requests.exceptions.ConnectionError:
        raise HTTPException(status_code=503, detail="No se pudo conectar con Airflow")
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/task-logs/{dag_id}/{dag_run_id}/{task_id}/{try_number}")
async def get_task_logs(dag_id: str, dag_run_id: str, task_id: str, try_number: int):
    """
    Obtiene los logs crudos de una task específica.
    """
    try:
        token = obtener_token_airflow()

        dag_run_id_encoded = quote(dag_run_id, safe='')
        url = f"{AIRFLOW_URL}/api/v2/dags/{dag_id}/dagRuns/{dag_run_id_encoded}/taskInstances/{task_id}/logs/{try_number}"

        print(f"Llamando a Airflow: {url}")

        response = requests.get(
            url,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json"
            },
            timeout=15
        )

        print(f"Status: {response.status_code}")

        if not response.ok:
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Error al obtener logs: {response.text}"
            )

        return response.json()

    except requests.exceptions.ConnectionError:
        raise HTTPException(status_code=503, detail="No se pudo conectar con Airflow")
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    
@app.get("/active-runs/{dag_id}")
async def get_active_runs(dag_id: str):
    """
    Obtiene los runs activos (running o queued) de un DAG.
    Devuelve el más reciente.
    """
    try:
        token = obtener_token_airflow()

        # Pedir runs filtrados por estado activo
        url = f"{AIRFLOW_URL}/api/v2/dags/{dag_id}/dagRuns"
        params = {
            "state": ["running", "queued"],
            "order_by": "-start_date",
            "limit": 1
        }

        print(f"Buscando runs activos de: {dag_id}")

        response = requests.get(
            url,
            params=params,
            headers={"Authorization": f"Bearer {token}"},
            timeout=10
        )

        print(f"Status: {response.status_code}")

        if not response.ok:
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Error al obtener runs activos: {response.text}"
            )

        return response.json()

    except requests.exceptions.ConnectionError:
        raise HTTPException(status_code=503, detail="No se pudo conectar con Airflow")
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    
class SearchRutsRequest(BaseModel):
    ruts: list[str]
    etl: str       # 'andes' o 'amdocs'
    database: str  # 'origen' o 'destino'

@app.post("/search-ruts")
async def search_ruts(req: SearchRutsRequest):
    """
    Busca RUTs en las bases de datos según ETL y DB seleccionada.
    Los RUTs llegan SIN el último dígito (parseados en el frontend).
    """
    try:
        ruts_input = set(req.ruts)
        print(f"Buscando {len(ruts_input)} ruts en ETL={req.etl}, DB={req.database}")

        if req.database == 'origen':
            if req.etl == 'andes':
                config_name = 'SBL_QA'
                query = QUERIES['andes_origen']
                col_rut = 'CUST_RUT'
                tabla_nombre = 'Siebel'
            elif req.etl == 'amdocs':
                config_name = 'OMS_QA'
                query = QUERIES['amdocs_origen']
                col_rut = 'RUT'
                tabla_nombre = 'OMS'
            elif req.etl == 'amdocs_2':
                config_name = 'OMS_QA_2'
                query = QUERIES['amdocs_origen_2']
                col_rut = 'RUT'
                tabla_nombre = 'OMS'
            else:
                raise HTTPException(status_code=400, detail=f"ETL desconocida: {req.etl}")

            print("======================================")
            print(f"ETL: {req.etl}")
            print(f"BASE: {config_name}")
            print("QUERY EJECUTADA:")
            print(query)
            print("======================================")

            with conectar_oracle(config_name) as conn:
                df = pd.read_sql(query, conn)

            print(f"Registros obtenidos: {len(df)}")

            ruts_db = set(df[col_rut].astype(str).apply(normalizar_rut_db).tolist())

            print(f"RUTS EN BASE: {len(ruts_db)}")
            print(f"RUTS BUSCADOS: {len(ruts_input)}")

            encontrados = sorted(list(ruts_input & ruts_db))
            no_encontrados = sorted(list(ruts_input - ruts_db))

            return {
                "tipo": "origen",
                "etl": req.etl,
                "database": req.database,
                "total": len(req.ruts),
                "tablas": [{
                    "nombre": tabla_nombre,
                    "encontrados": encontrados,
                    "no_encontrados": no_encontrados
                }]
            }

        elif req.database == 'destino' and req.etl != 'amdocs_2':
            try:
                ruts_numericos = [int(r) for r in req.ruts]
            except ValueError:
                raise HTTPException(status_code=400, detail="Los RUTs deben ser numéricos")

            if len(ruts_numericos) == 0:
                raise HTTPException(status_code=400, detail="No hay RUTs válidos")

            # Para F_PRODUCT (CUST_ID numérico): lista de números separados por coma
            ruts_str = ','.join(str(r) for r in ruts_numericos)
            # Para CUSTOMER (CUST_RUT texto): lista entre comillas

            tablas_resultado = []

            with conectar_oracle('ODS') as conn:
                # CUSTOMER: query con SUBSTR, devuelve CUST_RUT con guión, hay que normalizar
                query_customer = QUERIES['destino_customer'].replace('{ruts}', ruts_str)
                
                print(f"RUTS RECIBIDOS: {req.ruts}")
                print(f"RUTS NUMERICOS: {ruts_numericos}")
                print(f"RUTS STRING: {ruts_str}")

                print("Ejecutando query en CUSTOMER")

                print("===== QUERY CUSTOMER =====")
                print(query_customer)
                print("==========================")

                df_customer = pd.read_sql(query_customer, conn)

                ruts_customer = set(
                    df_customer['CUST_ID']
                    .astype(str)
                    .tolist()
                )

                encontrados = sorted(list(ruts_input & ruts_customer))
                no_encontrados = sorted(list(ruts_input - ruts_customer))
                tablas_resultado.append({
                    "nombre": "CUSTOMER",
                    "encontrados": encontrados,
                    "no_encontrados": no_encontrados
                })

                # F_PRODUCT: CUST_ID ya viene sin verificador, comparar directo
                query_fproduct = QUERIES['destino_f_product'].replace('{ruts}', ruts_str)
                print(f"Ejecutando query en F_PRODUCT")

                print("===== QUERY F_PRODUCT =====")
                print(query_fproduct)
                print("===========================")

                df_fproduct = pd.read_sql(query_fproduct, conn)
                ruts_fproduct = set(df_fproduct['CUST_ID'].astype(str).tolist())

                encontrados = sorted(list(ruts_input & ruts_fproduct))
                no_encontrados = sorted(list(ruts_input - ruts_fproduct))
                tablas_resultado.append({
                    "nombre": "F_PRODUCT",
                    "encontrados": encontrados,
                    "no_encontrados": no_encontrados
                })
                
        elif req.database == 'destino' and req.etl == 'amdocs_2':
            try:
                ruts_numericos = [int(r) for r in req.ruts]
            except ValueError:
                raise HTTPException(status_code=400, detail="Los RUTs deben ser numéricos")

            if len(ruts_numericos) == 0:
                raise HTTPException(status_code=400, detail="No hay RUTs válidos")

            # Para F_PRODUCT (CUST_ID numérico): lista de números separados por coma
            ruts_str = ','.join(str(r) for r in ruts_numericos)
            # Para CUSTOMER (CUST_RUT texto): lista entre comillas

            tablas_resultado = []

            with conectar_oracle('ODS_2') as conn:
                # CUSTOMER: query con SUBSTR, devuelve CUST_RUT con guión, hay que normalizar
                query_customer = QUERIES['destino_customer_2'].replace('{ruts}', ruts_str)
                
                print(f"RUTS RECIBIDOS: {req.ruts}")
                print(f"RUTS NUMERICOS: {ruts_numericos}")
                print(f"RUTS STRING: {ruts_str}")

                print("Ejecutando query en CUSTOMER")

                print("===== QUERY CUSTOMER =====")
                print(query_customer)
                print("==========================")

                df_customer = pd.read_sql(query_customer, conn)

                ruts_customer = set(
                    df_customer['CUST_ID']
                    .astype(str)
                    .tolist()
                )

                encontrados = sorted(list(ruts_input & ruts_customer))
                no_encontrados = sorted(list(ruts_input - ruts_customer))
                tablas_resultado.append({
                    "nombre": "CUSTOMER",
                    "encontrados": encontrados,
                    "no_encontrados": no_encontrados
                })

                # F_PRODUCT: CUST_ID ya viene sin verificador, comparar directo
                query_fproduct = QUERIES['destino_f_product_2'].replace('{ruts}', ruts_str)
                print(f"Ejecutando query en F_PRODUCT")

                print("===== QUERY F_PRODUCT =====")
                print(query_fproduct)
                print("===========================")

                df_fproduct = pd.read_sql(query_fproduct, conn)
                ruts_fproduct = set(df_fproduct['CUST_ID'].astype(str).tolist())

                encontrados = sorted(list(ruts_input & ruts_fproduct))
                no_encontrados = sorted(list(ruts_input - ruts_fproduct))
                tablas_resultado.append({
                    "nombre": "F_PRODUCT",
                    "encontrados": encontrados,
                    "no_encontrados": no_encontrados
                })

            return {
                "tipo": "destino",
                "etl": req.etl,
                "database": req.database,
                "total": len(req.ruts),
                "tablas": tablas_resultado
            }
        else:
            raise HTTPException(status_code=400, detail=f"DB desconocida: {req.database}")

    except oracledb.DatabaseError as e:
        print(f"Error Oracle: {e}")
        raise HTTPException(status_code=500, detail=f"Error de base de datos: {str(e)}")
    except HTTPException:
        raise
    except Exception as e:
        print(f"Error general: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    
@app.get("/test-sbl")
async def test_sbl():
    try:
        conn = oracledb.connect(
            user="qavtr01",
            password="qavtr012021",
            dsn="SIEBELQA"
        )

        conn.close()

        return {"status": "OK"}

    except Exception as e:
        return {"error": str(e)}
    
@app.get("/show-tns")
async def show_tns():
    import os

    try:
        path = r"C:\oracle\instantclient_23_0\network\admin\tnsnames.ora"

        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            content = f.read()

        return {
            "exists": os.path.exists(path),
            "contains_sblqa": "SBLQA" in content,
            "first_500_chars": content[:500]
        }

    except Exception as e:
        return {"error": str(e)}
    
@app.get("/show-sblqa")
async def show_sblqa():
    path = r"C:\oracle\instantclient_23_0\network\admin\tnsnames.ora"

    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        content = f.read()

    pos = content.upper().find("SBLQA")

    if pos == -1:
        return {"found": False}

    return {
        "found": True,
        "snippet": content[max(0, pos-200):pos+800]
    }
    
@app.get("/oracle-mode")
async def oracle_mode():

    return {
        "is_thin_mode": oracledb.is_thin_mode()
    }
    
@app.get("/test-sbl-direct")
async def test_sbl_direct():

    try:
        dsn = """
        (DESCRIPTION=
          (ADDRESS=(PROTOCOL=TCP)(HOST=10.43.204.103)(PORT=1521))
          (CONNECT_DATA=
            (SERVICE_NAME=SBLQA)
          )
        )
        """

        conn = oracledb.connect(
            user="qavtr01",
            password="qavtr012021",
            dsn=dsn
        )

        conn.close()

        return {"status": "OK"}

    except Exception as e:
        return {"error": str(e)}
    
@app.get("/oracle-info")
async def oracle_info():

    return {
        "thin": oracledb.is_thin_mode(),
        "clientversion": oracledb.clientversion()
    }
    
@app.get("/test-oms")
async def test_oms():
    try:
        conn = oracledb.connect(
            user="CHI3OMS",
            password="CHI3OMS",
            dsn="(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=10.35.2.82)(PORT=1710))(CONNECT_DATA=(SERVICE_NAME=CHIOMS8)))"
        )
        conn.close()
        return {"status":"OK"}
    except Exception as e:
        return {"error":str(e)}
    
@app.get("/test-ods")
async def test_ods():
    try:
        conn = oracledb.connect(
            user="ods",
            password="ods",
            dsn="(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=10.38.14.134)(PORT=1521))(CONNECT_DATA=(SERVER=DEDICATED)(SERVICE_NAME=ODSTEST2)))"
        )
        conn.close()
        return {"status":"OK"}
    except Exception as e:
        return {"error":str(e)}