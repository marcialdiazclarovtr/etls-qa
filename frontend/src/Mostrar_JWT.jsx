import { useState } from 'react';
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

  return (
    <div className="app">
      <div className="card">
        <h1>Prueba JWT - Airflow</h1>
        <p className="subtitle">Obtener token vía backend FastAPI</p>

        <div className="form">
          <label>
            Usuario
            <input
              type="text"
              value={username}
              onChange={(e) => setUsername(e.target.value)}
              placeholder="admin"
            />
          </label>

          <label>
            Contraseña
            <input
              type="password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              placeholder="••••••••"
            />
          </label>

          <button
            onClick={getToken}
            disabled={loading || !username || !password}
            className="btn-primary"
          >
            {loading ? 'Obteniendo...' : 'Obtener Token'}
          </button>
        </div>

        {error && (
          <div className="error">
            <strong>Error:</strong> {error}
          </div>
        )}

        {token && (
          <div className="result">
            <div className="result-header">
              <strong>Token obtenido:</strong>
              <button onClick={copyToken} className="btn-copy">Copiar</button>
            </div>
            <textarea readOnly value={token} className="token-box" />
          </div>
        )}
      </div>
    </div>
  );
}

export default App;
