const TOKEN_KEY = "telemetryDashboardToken";
let currentAgent = "";

const tokenInput = () => document.getElementById("token");
const authState = () => document.getElementById("auth-state");

function currentToken() {
  return tokenInput().value.trim();
}

function authHeaders() {
  return { Authorization: `Bearer ${currentToken()}` };
}

async function apiRequest(path, options = {}) {
  const response = await fetch(path, {
    ...options,
    headers: { ...authHeaders(), ...(options.headers || {}) },
  });
  if (response.status === 401) {
    authState().textContent = "token inválido";
    throw new Error("No autorizado");
  }
  if (!response.ok) {
    throw new Error(`HTTP ${response.status}`);
  }
  return response.json();
}

function setAuthState(text) {
  authState().textContent = text;
}

function saveToken() {
  sessionStorage.setItem(TOKEN_KEY, currentToken());
  setAuthState(currentToken() ? "token guardado" : "sin token");
}

function loadToken() {
  const saved = sessionStorage.getItem(TOKEN_KEY) || "";
  tokenInput().value = saved;
  setAuthState(saved ? "token cargado" : "sin token");
}

async function refreshStats() {
  const stats = await apiRequest("/stats");
  document.getElementById("stats").textContent = JSON.stringify(stats, null, 2);
}

async function refreshAgents() {
  const agents = await apiRequest("/agents");
  const select = document.getElementById("agent-select");
  const previous = currentAgent;
  select.innerHTML = "";
  for (const agent of agents) {
    const option = document.createElement("option");
    option.value = agent.agent_id;
    option.textContent = agent.agent_id;
    select.appendChild(option);
  }
  currentAgent = agents.some((agent) => agent.agent_id === previous)
    ? previous
    : agents[0]?.agent_id || "";
  if (currentAgent) {
    select.value = currentAgent;
  }
  await refreshSeries();
}

function drawSeries(metrics) {
  const canvas = document.getElementById("chart");
  const ctx = canvas.getContext("2d");
  ctx.clearRect(0, 0, canvas.width, canvas.height);
  if (!metrics.length) {
    return;
  }
  const series = [
    { key: "cpu", color: "#e74c3c" },
    { key: "ram", color: "#3498db" },
    { key: "disk", color: "#2ecc71" },
  ];
  const maxValue = 100;
  for (const item of series) {
    ctx.beginPath();
    ctx.strokeStyle = item.color;
    ctx.lineWidth = 2;
    metrics.forEach((metric, index) => {
      const value = Number(metric[item.key] || 0);
      const x = (index / Math.max(metrics.length - 1, 1)) * canvas.width;
      const y = canvas.height - (Math.min(value, maxValue) / maxValue) * canvas.height;
      if (index === 0) {
        ctx.moveTo(x, y);
      } else {
        ctx.lineTo(x, y);
      }
    });
    ctx.stroke();
  }
}

async function refreshSeries() {
  if (!currentAgent) {
    drawSeries([]);
    return;
  }
  const params = new URLSearchParams({ limit: "120" });
  const encoded = encodeURIComponent(currentAgent);
  const metrics = await apiRequest(`/agents/${encoded}/metrics?${params}`);
  drawSeries(metrics.slice().reverse());
}

async function refreshEvents() {
  const events = await apiRequest("/events?limit=100");
  const body = document.getElementById("events-body");
  body.innerHTML = "";
  for (const event of events) {
    const row = document.createElement("tr");
    for (const value of [event.ts, event.agent_id, event.type, JSON.stringify(event.detail || {})]) {
      const cell = document.createElement("td");
      cell.textContent = value == null ? "" : String(value);
      row.appendChild(cell);
    }
    body.appendChild(row);
  }
}

async function refreshAll() {
  if (!currentToken()) {
    setAuthState("sin token");
    return;
  }
  try {
    await refreshStats();
    await refreshAgents();
    await refreshEvents();
    setAuthState("conectado");
  } catch (error) {
    setAuthState(String(error.message || error));
  }
}

async function submitOverride(event) {
  event.preventDefault();
  if (!currentAgent) {
    document.getElementById("override-result").textContent = "sin agente seleccionado";
    return;
  }
  const state = document.getElementById("override-state").value;
  const force = document.getElementById("override-force").checked;
  const encoded = encodeURIComponent(currentAgent);
  try {
    const result = await apiRequest(`/agents/${encoded}/control`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ state, force }),
    });
    document.getElementById("override-result").textContent = `publicado: ${result.channel}`;
  } catch (error) {
    document.getElementById("override-result").textContent = String(error.message || error);
  }
}

document.addEventListener("DOMContentLoaded", () => {
  loadToken();
  document.getElementById("save-token").addEventListener("click", () => {
    saveToken();
    refreshAll();
  });
  document.getElementById("agent-select").addEventListener("change", (event) => {
    currentAgent = event.target.value;
    refreshSeries();
  });
  document.getElementById("override-form").addEventListener("submit", submitOverride);
  refreshAll();
  setInterval(refreshAll, 5000);
});
