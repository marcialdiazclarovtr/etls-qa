import { useState, useEffect } from 'react';
import './App.css';
import fondoClaro from './assets/fondo_claro.jpeg';

// El frontend solo conoce al backend, no a Airflow
const API_URL = import.meta.env.VITE_API_URL || 'http://localhost:8000';

function App() {

  // Credenciales para obtener el JWT de Airflow
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [token, setToken] = useState('');
  const [error, setError] = useState('');

  // Pantalla de carga (loading)
  const [loading, setLoading] = useState(false);

  // Estado para saber si el ambiente de Airflow está abierto (11am - 10pm)
  const [ambienteAbierto, setAmbienteAbierto] = useState(true);

  useEffect(() => {
    const verificarHorario = () => {
      const hora = new Date().getHours();
      const abierto = hora >= 11 && hora < 22;

      console.log(`Hora actual: ${hora} | Ambiente abierto: ${abierto}`);

      setAmbienteAbierto(abierto);
    };

    verificarHorario(); // chequear al cargar
    const interval = setInterval(verificarHorario, 60000); // re-chequear cada minuto

    return () => clearInterval(interval);
  }, []);

  const getToken = async () => {
    setError('');
    setToken('');
    setLoading(true);

    try {
      const res = await fetch(`${API_URL}/auth/token`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ username, password })
      });

      const data = await res.json();

      if (!res.ok) {
        throw new Error(data.detail || `Error ${res.status}`);
      }

      setToken(data.access_token);
    } catch (e) {
      setError(e.message);
    } finally {
      setLoading(false);
    }
  };

  const copyToken = () => {
    navigator.clipboard.writeText(token);
    alert('Token copiado al portapapeles');
  };

  const triggerDag = async (dagId) => {
    try {
        const res = await fetch(`${API_URL}/trigger/${dagId}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' }
        });

        const data = await res.json();

        if (!res.ok) {
        throw new Error(data.detail || `Error ${res.status}`);
        }

        alert(`DAG ${dagId} ejecutado correctamente. Run ID: ${data.dag_run_id}`);
    } catch (e) {
        alert(`Error al ejecutar ${dagId}`);
    }
    };

  return (
    <div
        className="app"
        style={{ backgroundImage: `url(${fondoClaro})` }}
    >
        {!ambienteAbierto && (
          <div className="overlay">
            <div className="overlay-box">
              <h2>⚠️ Ambiente cerrado</h2>
              <p>No se pueden ejecutar las ETL, el ambiente de desarrollo de Airflow está cerrado.</p>
              <p>El ambiente abre entre <strong>11am y 10pm</strong>.</p>
            </div>
          </div>
        )}
      
      <header className="header">
        <h1>ETLs QA</h1>
        </header>

        <section className="etls">
            <div className="etl-item">
                <span className="etl-name">ETL Andes</span>
                <button
                className="btn-play"
                title="Ejecutar ETL Andes"
                onClick={() => triggerDag('seq_hfc_andes_qa')}
                disabled={!ambienteAbierto}
                >▶</button>
            </div>

            <div className="etl-item">
                <span className="etl-name">ETL Amdocs</span>
                <button
                className="btn-play"
                title="Ejecutar ETL Amdocs"
                onClick={() => triggerDag('NEWwa_QA')}
                disabled={!ambienteAbierto}
                >▶</button>
            </div>
            </section>
    </div>
    );
}

export default App;
