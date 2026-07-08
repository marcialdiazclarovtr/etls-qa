import { useState, useEffect, useRef } from 'react';
import './App.css';
import fondoClaro from './assets/fondo_claro.jpeg';

// El frontend solo conoce al backend, no a Airflow
const API_URL = import.meta.env.VITE_API_URL || 'http://localhost:8000';

// Lista de DAGs conocidos que pueden estar corriendo
const KNOWN_DAGS = ['seq_hfc_andes_qa', 'NEWwa_QA'];

function App() {

  // Credenciales para obtener el JWT de Airflow
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [token, setToken] = useState('');
  const [error, setError] = useState('');

  // Ver manual 
  const [showManual, setShowManual] = useState(false);

  // Buscador de RUTs
  const [rutsInput, setRutsInput] = useState('');
  const [selectedETL, setSelectedETL] = useState('');
  const [selectedDB, setSelectedDB] = useState('');
  const [searchResult, setSearchResult] = useState(null);
  const [searchLoading, setSearchLoading] = useState(false);
  const [rutsMapping, setRutsMapping] = useState({});

  // Monitoreo de tasks de un run
  const [runs, setRuns] = useState({});
  const [selectedTasks, setSelectedTasks] = useState({});
  const [taskLogs, setTaskLogs] = useState({});
  const [userClosedLogs, setUserClosedLogs] = useState({});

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

  // Al cargar la página, detectar si hay runs activos en Airflow
  useEffect(() => {
    const detectarRunsActivos = async () => {
      for (const dagId of KNOWN_DAGS) {
        try {
          const res = await fetch(`${API_URL}/active-runs/${dagId}`);
          const data = await res.json();
          if (!res.ok) continue;

          const dagRuns = data.dag_runs || [];
          if (dagRuns.length > 0) {
            const activeRun = dagRuns[0];
            console.log(`Run activo detectado para ${dagId}: ${activeRun.dag_run_id}`);

            setRuns(prev => ({
              ...prev,
              [dagId]: {
                dagRunId: activeRun.dag_run_id,
                tasks: [],
                finished: false
              }
            }));
            setSelectedTasks(prev => ({ ...prev, [dagId]: null }));
            setTaskLogs(prev => ({ ...prev, [dagId]: '' }));
            setUserClosedLogs(prev => ({ ...prev, [dagId]: false }));
          }
        } catch (e) {
          console.error(`Error detectando runs activos de ${dagId}:`, e.message);
        }
      }
    };

    detectarRunsActivos();
  }, []); // Solo al montar la app

  // Polling
  // Refs para leer el state actual sin causar re-ejecuciones del useEffect
  const runsRef = useRef(runs);
  const userClosedLogsRef = useRef(userClosedLogs);
  const selectedTasksRef = useRef(selectedTasks);

  useEffect(() => { runsRef.current = runs; }, [runs]);
  useEffect(() => { userClosedLogsRef.current = userClosedLogs; }, [userClosedLogs]);
  useEffect(() => { selectedTasksRef.current = selectedTasks; }, [selectedTasks]);

  const numRuns = Object.keys(runs).length;

  useEffect(() => {
    const fetchAllTasks = async () => {
      const currentRuns = runsRef.current;
      const activeIds = Object.keys(currentRuns).filter(id => !currentRuns[id].finished);

      if (activeIds.length === 0) {
        console.log('No hay runs activos, saltando llamadas');
        return;
      }

      for (const dagId of activeIds) {
        try {
          const dagRunId = currentRuns[dagId].dagRunId;
          const res = await fetch(`${API_URL}/tasks/${dagId}/${encodeURIComponent(dagRunId)}`);
          const data = await res.json();
          if (!res.ok) throw new Error(data.detail);

          const taskList = data.task_instances || [];
          const finalStates = ['success', 'failed', 'upstream_failed', 'skipped'];
          const allFinished = taskList.length > 0 && taskList.every(t => finalStates.includes(t.state));

          setRuns(prev => ({
            ...prev,
            [dagId]: { ...prev[dagId], tasks: taskList, finished: allFinished }
          }));

          if (!userClosedLogsRef.current[dagId]) {
            const runningTask = taskList.find(t => t.state === 'running');
            const current = selectedTasksRef.current[dagId];
            const currentStillRunning = current && taskList.find(
              t => t.task_id === current.task_id && t.state === 'running'
            );
            if (runningTask && !currentStillRunning) {
              setSelectedTasks(prev => ({ ...prev, [dagId]: runningTask }));
              fetchTaskLogs(dagId, dagRunId, runningTask);
            }
          }
        } catch (e) {
          console.error(`Error obteniendo tasks de ${dagId}:`, e.message);
        }
      }
    };

    // Llamada inmediata al cargar
    fetchAllTasks();

    // Polling cada 30 segundos
    const interval = setInterval(fetchAllTasks, 15000);
    return () => clearInterval(interval);
  }, [numRuns]); // ← Se re-ejecuta cuando se agrega/quita un run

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

      setRuns(prev => ({
        ...prev,
        [dagId]: { dagRunId: data.dag_run_id, tasks: [], finished: false }
      }));
      setSelectedTasks(prev => ({ ...prev, [dagId]: null }));
      setTaskLogs(prev => ({ ...prev, [dagId]: '' }));
      setUserClosedLogs(prev => ({ ...prev, [dagId]: false }));
    } catch (e) {
      alert(`Error al ejecutar ${dagId}`);
    }
  };

  const fetchTaskLogs = async (dagId, dagRunId, task) => {
    setSelectedTasks(prev => ({ ...prev, [dagId]: task }));
    setUserClosedLogs(prev => ({ ...prev, [dagId]: false }));
    setTaskLogs(prev => ({ ...prev, [dagId]: 'Cargando logs...' }));

    try {
      const tryNum = task.try_number || 1;
      const res = await fetch(
        `${API_URL}/task-logs/${dagId}/${encodeURIComponent(dagRunId)}/${task.task_id}/${tryNum}`
      );
      const data = await res.json();
      if (!res.ok) throw new Error(data.detail);

      let logsText = '';
      if (typeof data.content === 'string') {
        logsText = data.content;
      } else if (Array.isArray(data.content)) {
        logsText = data.content.map(c => c.event || JSON.stringify(c)).join('\n');
      } else {
        logsText = JSON.stringify(data, null, 2);
      }
      setTaskLogs(prev => ({ ...prev, [dagId]: logsText }));
    } catch (e) {
      setTaskLogs(prev => ({ ...prev, [dagId]: `Error obteniendo logs: ${e.message}` }));
    }
  };

  const closeLogs = (dagId) => {
    setSelectedTasks(prev => ({ ...prev, [dagId]: null }));
    setUserClosedLogs(prev => ({ ...prev, [dagId]: true }));
  };

  // Parsea los RUTs y devuelve { truncado: rut sin último dígito, original: rut completo }
  const parseRuts = (text) => {
    return text
      .split(/[,;\n\s]+/)
      .filter(r => r.length > 0)
      .map(original => {
        // Limpia puntos, espacios y guiones, luego quita el dígito verificador
        const truncado = original.trim().replace(/[\s.\-]/g, '').slice(0, -1);
        return { truncado, original: original.trim() };
      })
      .filter(r => r.truncado.length > 0);
  };

  const searchRuts = async () => {
    const rutsParsed = parseRuts(rutsInput);
    if (rutsParsed.length === 0) {
      alert('Ingresa al menos un RUT');
      return;
    }
    if (!selectedETL || !selectedDB) {
      alert('Selecciona ETL y base de datos');
      return;
    }

    // Construir mapping y lista para enviar
    const mapping = {};
    const ruts = rutsParsed.map(r => {
      mapping[r.truncado] = r.original;
      return r.truncado;
    });
    setRutsMapping(mapping);

    setSearchLoading(true);
    setSearchResult(null);

    try {
      const res = await fetch(`${API_URL}/search-ruts`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          ruts,
          etl: selectedETL,
          database: selectedDB
        })
      });

      const data = await res.json();
      if (!res.ok) throw new Error(data.detail || 'Error en búsqueda');

      setSearchResult(data);
    } catch (e) {
      alert(`Error en búsqueda: ${e.message}`);
    } finally {
      setSearchLoading(false);
    }
  };

  const sortTasks = (tasks) => {
    const order = { success: 0, failed: 0, upstream_failed: 0, skipped: 0, running: 1 };
    return [...tasks].sort((a, b) => {
      const oa = order[a.state] ?? 2;
      const ob = order[b.state] ?? 2;
      if (oa !== ob) return oa - ob;
      return (a.start_date || '').localeCompare(b.start_date || '');
    });
  };

  const LogLine = ({ line }) => {
    const re = /^\[([^\]]+)\]\s+(INFO|WARNING|ERROR|DEBUG)\s+-\s+(.+?)(?::\s+source="([^"]+)")?\s*$/;
    const match = line.match(re);
    if (!match) return <div className="log-line plain">{line}</div>;
    const [, timestamp, level, message, source] = match;
    return (
      <div className="log-line">
        <span className="log-timestamp">[{timestamp}]</span>{' '}
        <span className={`log-level log-${level.toLowerCase()}`}>{level}</span>
        {' - '}
        <span className="log-message">{message}</span>
        {source && (
          <>
            <span className="log-separator">: source=</span>
            <span className="log-source">"{source}"</span>
          </>
        )}
      </div>
    );
  };

  return (
    <div
        className="app"
        style={{ backgroundImage: `url(${fondoClaro})` }}
    >

      <button className="btn-manual" onClick={() => setShowManual(true)}>
        Ver manual 📖 <span className="btn-manual-hint">(click aquí)</span>
      </button>

      {showManual && (
        <div className="manual-overlay" onClick={() => setShowManual(false)}>
          <div className="manual-box" onClick={(e) => e.stopPropagation()}>
            <button
              className="manual-close"
              onClick={() => setShowManual(false)}
              aria-label="Cerrar"
            >✕</button>

            <h2>Manual de uso</h2>

            <section>
              <h3>🎯 ¿Qué hace esta página?</h3>
              <p>
                Permite ejecutar y monitorear las ETLs del ambiente QA de Airflow, además
                de verificar si ciertos RUTs están presentes en las bases de datos de origen (SBL_QA / OMS_QA)
                o destino (ODS) antes de correr una ETL.
              </p>
            </section>

            <section>
              <h3>▶️ Ejecutar una ETL</h3>
              <ol>
                <li>Ve que ETL necesitas correr, la ETL Andes corresponde a números fijos y la de Amdocs a números móviles.</li>
                <li>Haz click en el botón verde ▶ junto al nombre de la ETL para ejecutarla.</li>
                <li>Aparecerá una caja a la derecha mostrando el proceso de ejecución de la ETL en tiempo real.</li>
                <li>Puedes hacer click en cualquier otra task para ver sus logs.</li>
                <li>La barra circular indica el progreso (tasks completadas / total).</li>
              </ol>
            </section>

            <section>
              <h3>🟢 Estados de las tasks</h3>
              <ul>
                <li><strong>SUCCESS</strong> – Task finalizada correctamente</li>
                <li><strong>RUNNING</strong> – Task en ejecución</li>
                <li><strong>QUEUED / SCHEDULED</strong> – Esperando turno</li>
                <li><strong>FAILED</strong> – La task falló</li>
                <li><strong>UPSTREAM_FAILED</strong> – Una task anterior falló</li>
                <li><strong>SKIPPED</strong> – Task omitida</li>
              </ul>
            </section>

            <section>
              <h3>⏰ Horario del ambiente</h3>
              <p>
                El ambiente de Airflow (plataforma donde se ejecutan las ETLs) está abierto de <strong>11am a 10pm</strong>. Fuera de
                ese horario, los botones de ejecución se deshabilitan automáticamente.
              </p>
            </section>

            <section>
              <h3>🔒 Ejecuciones simultáneas</h3>
              <p>
                Si una ETL ya está corriendo, su botón se deshabilita (gris) para evitar
                ejecutarla dos veces en paralelo. Se rehabilita automáticamente al
                terminar.
              </p>
            </section>

            <section>
              <h3>🔍 Buscador de RUTs</h3>
              <p>
                Sirve para verificar si los RUTs ya están en la base de datos de destino o si están en la base de datos de origen, y asi ver si es necesario ejecutar la ETL (si los ruts ya están en la base de datos de destino no es necesario ejecutar la ETL).
              </p>
              <ol>
                <li>Pega los RUTs en el cuadro (acepta varios formatos: con guión, con puntos, separados por coma, espacio o salto de línea).</li>
                <li>Selecciona la <strong>ETL</strong>: Andes o Amdocs.</li>
                <li>Selecciona la <strong>BDD</strong>: Origen o Destino.</li>
                <li>Click en ▶ y verás los RUTs encontrados / no encontrados.</li>
              </ol>
              <p>
                <strong>Origen</strong> → verifica si los datos serán extraidos por la ETL.<br />
                <strong>Destino</strong> → verifica si los datos fueron movidos por la ETL.
              </p>
            </section>

            <section>
              <h3>💡 Tips</h3>
              <ul>
                <li>Si abres la página y una ETL ya estaba corriendo, los logs aparecen automáticamente desde donde va.</li>
                <li>Los logs se actualizan en vivo cada 15 segundos.</li>
                <li>Si cierras los logs de una task con la ✕, no volverán a abrirse solos.</li>
              </ul>
            </section>
          </div>
        </div>
      )}

      <header className="header">
        <h1>ETLs QA</h1>
        </header>

        <div className="main-grid">
          <section className="etls">
            <div className="etl-item">
              <span className="etl-name">ETL Andes (seq_hfc_andes_qa)</span>
              <button
                className="btn-play"
                title={runs['seq_hfc_andes_qa'] && !runs['seq_hfc_andes_qa'].finished
                  ? 'ETL Andes ya está en ejecución'
                  : 'Ejecutar ETL Andes'}
                onClick={() => triggerDag('seq_hfc_andes_qa')}
                disabled={!ambienteAbierto || (runs['seq_hfc_andes_qa'] && !runs['seq_hfc_andes_qa'].finished)}
              >▶</button>
            </div>

            <div className="etl-item">
              <span className="etl-name">ETL Amdocs - PMX 3 (NEWwa_QA) </span>
              <button
                className="btn-play"
                title={runs['NEWwa_QA'] && !runs['NEWwa_QA'].finished
                  ? 'ETL Amdocs ya está en ejecución'
                  : 'Ejecutar ETL Amdocs'}
                onClick={() => triggerDag('NEWwa_QA')}
                disabled={!ambienteAbierto || (runs['NEWwa_QA'] && !runs['NEWwa_QA'].finished)}
              >▶</button>
            </div>

            <div className="etl-item">
              <span className="etl-name">ETL Amdocs - PMX 2 (NEWwa_QA)</span>
              <button
                className="btn-play"
                title={runs['NEWwa_QA_2'] && !runs['NEWwa_QA_2'].finished
                  ? 'ETL Amdocs ya está en ejecución'
                  : 'Ejecutar ETL Amdocs'}
                onClick={() => triggerDag('NEWwa_QA_2')}
                disabled={!ambienteAbierto || (runs['NEWwa_QA_2'] && !runs['NEWwa_QA_2'].finished)}
              >▶</button>
            </div>
          </section>

          <section className="runs-container">
          {!ambienteAbierto ? (
            <div className="logs-section ambiente-cerrado">
              <h2>⚠️ Ambiente cerrado</h2>
              <p>No se pueden ejecutar las ETL, el ambiente de desarrollo de Airflow está cerrado.</p>
              <p>El ambiente abre entre <strong>11am y 10pm</strong>.</p>
            </div>
          ) : (
            <>
              {Object.keys(runs).length === 0 && (
                <div className="logs-section">
                  <h3>Logs de ejecución</h3>
                  <div className="logs-box">
                    <p className="logs-empty">Ejecuta una ETL para ver sus tasks en vivo</p>
                  </div>
                </div>
              )}

              {Object.entries(runs).map(([dagId, runData]) => {
              const sortedTasks = sortTasks(runData.tasks || []);
              const selected = selectedTasks[dagId];
              const logs = taskLogs[dagId] || '';
              const logLines = logs.split('\n');

              return (
                <div key={dagId} className="logs-section">
                  <div className="run-header-row">
                  <h3>
                    {dagId} - {dagId === 'seq_hfc_andes_qa' ? 'Andes' : dagId === 'NEWwa_QA' ? 'Amdocs' : ''}
                    {runData.finished ? ' ✅ finalizado' : ' (en ejecución)'}
                  </h3>
                  {sortedTasks.length > 0 && (() => {
                    const finalStates = ['success', 'failed', 'upstream_failed', 'skipped'];
                    const done = sortedTasks.filter(t => finalStates.includes(t.state)).length;
                    const total = sortedTasks.length;
                    const percent = Math.round((done / total) * 100);
                    const failed = sortedTasks.some(t => t.state === 'failed' || t.state === 'upstream_failed');
                    return (
                      <div className="progress-wrapper" title={`${done}/${total} tasks completadas`}>
                        <svg className="progress-ring" width="40" height="40">
                          <circle
                            className="progress-ring-bg"
                            cx="20" cy="20" r="16"
                            fill="none"
                            strokeWidth="4"
                          />
                          <circle
                            className={`progress-ring-fill ${failed ? 'failed' : ''}`}
                            cx="20" cy="20" r="16"
                            fill="none"
                            strokeWidth="4"
                            strokeDasharray={`${(percent / 100) * 100.5} 100.5`}
                            transform="rotate(-90 20 20)"
                          />
                        </svg>
                        <span className="progress-text">{done}/{total}</span>
                      </div>
                    );
                  })()}
                </div>
                  <div className="logs-box">
                    {sortedTasks.length === 0 && (
                      <p className="logs-empty">Esperando que arranquen las tasks...</p>
                    )}

                    <div className="tasks-list">
                      {sortedTasks.map((task) => (
                        <div key={task.task_id}>
                          <div
                            className={`task-item state-${task.state} ${selected?.task_id === task.task_id ? 'selected' : ''}`}
                            onClick={() => fetchTaskLogs(dagId, runData.dagRunId, task)}
                          >
                            <div className="task-header">
                              <span className="task-state">{task.state || 'pending'}</span>
                              <span className="task-id">{task.task_id}</span>
                            </div>
                          </div>

                          {selected?.task_id === task.task_id && (
                            <div className="task-logs-panel">
                              <div className="task-logs-header">
                                <span>Logs de: <strong>{task.task_id}</strong></span>
                                <button
                                  className="btn-close-logs"
                                  onClick={() => closeLogs(dagId)}
                                >✕</button>
                              </div>
                              <div className="task-logs-content">
                                {logLines.map((line, i) => (
                                  <LogLine key={i} line={line} />
                                ))}
                              </div>
                            </div>
                          )}
                        </div>
                      ))}
                    </div>
                  </div>
                </div>
              );
            })}
            </>
          )}
          </section>
        </div>
        <section className="search-section">
          <h3>Buscador de RUTs</h3>
          <div className="search-controls">
            <textarea
              className="input-ruts"
              placeholder="Ingrese RUTs aquí (separados por coma, espacio o salto de línea)"
              value={rutsInput}
              onChange={(e) => setRutsInput(e.target.value)}
              rows="3"
            />

            <select
              className="select-combo"
              value={selectedETL}
              onChange={(e) => setSelectedETL(e.target.value)}
            >
              <option value="">Seleccionar ETL</option>
              <option value="andes">ETL Andes (seq_hfc_andes_qa)</option>
              <option value="amdocs">ETL Amdocs - PMX 3 (NEWwa_QA)</option>
              <option value="amdocs_2">ETL Amdocs - PMX 2 (NEWwa_QA_2)</option>
            </select>

            <select
              className="select-combo"
              value={selectedDB}
              onChange={(e) => setSelectedDB(e.target.value)}
            >
              <option value="">Seleccionar BDD</option>
              <option value="origen">Origen</option>
              <option value="destino">Destino</option>
            </select>

            <button
              className="btn-play"
              title="Buscar RUTs"
              onClick={searchRuts}
              disabled={searchLoading || !rutsInput || !selectedETL || !selectedDB}
            >▶</button>
          </div>

          {searchResult && (
            <div className="search-result">
              {searchResult.tablas.map((tabla, idx) => (
                <div key={idx} className="search-result-table">
                  <h4>
                    {tabla.nombre}: {tabla.encontrados.length}/{searchResult.total} encontrados
                  </h4>
                  {tabla.no_encontrados.length > 0 && searchResult.tipo === 'destino' && (
                    <p className="search-warning">
                      ⚠️ Los siguientes ruts no están en el destino de la ETL (tabla {tabla.nombre}):
                      <br />
                      <span className="warning-ruts">
                        {tabla.no_encontrados.map(r => rutsMapping[r] || r).join(', ')}
                      </span>
                    </p>
                  )}
                  <div className="search-result-grid">
                    <div>
                      <strong>✅ Encontrados ({tabla.encontrados.length}):</strong>
                      <ul>
                        {tabla.encontrados.map((r, i) => <li key={i}>{rutsMapping[r] || r}</li>)}
                      </ul>
                    </div>
                    <div>
                      <strong>❌ No encontrados ({tabla.no_encontrados.length}):</strong>
                      <ul>
                        {tabla.no_encontrados.map((r, i) => <li key={i}>{rutsMapping[r] || r}</li>)}
                      </ul>
                    </div>
                  </div>
                </div>
              ))}
            </div>
          )}
        </section>
    </div>
    );
}

export default App;
