from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from dotenv import load_dotenv
import requests
import os
from datetime import datetime, timezone
from urllib.parse import quote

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