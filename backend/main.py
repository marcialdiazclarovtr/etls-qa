from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from dotenv import load_dotenv
import requests
import os
from datetime import datetime, timezone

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