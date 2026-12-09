"use strict";

const byId = (id) => document.getElementById(id);
const token = byId("token");
const key = byId("key");
const taskId = byId("task-id");
const feedback = byId("feedback");
const result = byId("result");
const queueHint = byId("queue-hint");

let connection = null;
let requestId = 0;
let busy = false;

function showMessage(message, isError = false) {
  feedback.textContent = message;
  feedback.dataset.error = isError;
}

function showResponse(method, data) {
  byId("last-method").textContent = method;
  result.textContent = data === undefined ? "" : JSON.stringify(data, null, 2);
  result.hidden = data === undefined;
}

function showTask(status) {
  const badge = byId("task-state");
  badge.textContent = status ?? "No task selected";
  badge.dataset.state = status?.toLowerCase() ?? "idle";
}

function showQueue(metrics = {}) {
  byId("lag").textContent = metrics.lag ?? "—";
  byId("pending").textContent = metrics.pending ?? "—";
  byId("dead-letters").textContent = metrics.dead_letter_count ?? "—";
}

function updateControls() {
  token.disabled = busy;
  byId("connect").disabled = busy;
  byId("submit-controls").disabled = busy || !connection?.tools.has("submit_task");
  byId("status-controls").disabled = busy || !connection?.tools.has("get_task_status");
  byId("refresh-queue").disabled = busy || !connection?.tools.has("get_queue_stats");
  const state = byId("connection-state");
  state.textContent = connection ? "Connected" : "Disconnected";
  state.dataset.state = connection ? "connected" : "disconnected";
}

function disconnect() {
  connection = null;
  taskId.value = "";
  showTask();
  showQueue();
  byId("task-detail").textContent = "Submissions fill in the task ID automatically.";
  queueHint.textContent = "Connect with an operator token to read queue metrics.";
  showResponse("");
  updateControls();
}

async function rpc(client, method, params) {
  const headers = {
    Authorization: "Bearer " + client.token,
    "Content-Type": "application/json",
    Accept: "application/json, text/event-stream",
  };
  if (client.version) headers["MCP-Protocol-Version"] = client.version;
  if (client.sessionId) headers["Mcp-Session-Id"] = client.sessionId;

  const message = { jsonrpc: "2.0", method, params };
  if (!method.startsWith("notifications/")) message.id = ++requestId;

  const response = await fetch("/mcp", {
    method: "POST",
    headers,
    body: JSON.stringify(message),
    redirect: "error",
  });
  if (response.status === 202) return undefined;

  const body = await response.json().catch(() => null);
  if (!response.ok || body?.error) {
    if (response.status === 401) {
      throw new Error("Token rejected. Use a client token from MCP_CLIENTS.");
    }
    const message = body?.error?.message ?? body?.code ?? ("HTTP " + response.status);
    throw new Error(message);
  }
  if (!body?.result) throw new Error("The MCP server returned an unreadable response.");

  if (method === "initialize") client.sessionId = response.headers.get("Mcp-Session-Id");
  return body.result;
}

async function run(message, action) {
  if (busy) return;
  busy = true;
  updateControls();
  showMessage(message);
  try {
    await action();
  } catch (error) {
    showMessage(error.message, true);
  } finally {
    busy = false;
    updateControls();
  }
}

async function callTool(name, args) {
  showResponse(name);
  const response = await rpc(connection, "tools/call", { name, arguments: args });
  const data = response.structuredContent ?? response.content;
  showResponse(name, data);
  if (response.isError) {
    throw new Error(data.message ?? response.content?.[0]?.text ?? "The tool returned an error.");
  }
  return data;
}

function newKey() {
  key.value = crypto.randomUUID();
}

newKey();
byId("new-key").addEventListener("click", newKey);
token.addEventListener("input", () => {
  disconnect();
  showMessage("Connect to list your available tools.");
});

byId("connect-form").addEventListener("submit", (event) => {
  event.preventDefault();
  const client = { token: token.value.trim(), version: null, sessionId: null };
  disconnect();
  run("Connecting to MCP…", async () => {
    const initialized = await rpc(client, "initialize", {
      protocolVersion: "2025-11-25",
      capabilities: {},
      clientInfo: { name: "ScaleFlow MCP Console", version: "1.0.0" },
    });
    client.version = initialized.protocolVersion;
    await rpc(client, "notifications/initialized", {});
    const discovered = await rpc(client, "tools/list", {});
    client.tools = new Set(discovered.tools.map((tool) => tool.name));
    connection = client;
    queueHint.textContent = client.tools.has("get_queue_stats")
      ? "Metrics for the ScaleFlow worker group."
      : "Queue metrics require an operator token.";
    showResponse("tools/list", [...client.tools]);
    showMessage("Connected. Choose a tool to test.");
  });
});

byId("submit-form").addEventListener("submit", (event) => {
  event.preventDefault();
  run("Submitting task…", async () => {
    let payload;
    try {
      payload = JSON.parse(byId("payload").value);
    } catch {
      throw new Error("Enter valid JSON in the payload field.");
    }
    const args = { title: byId("title").value, payload, idempotency_key: key.value };
    const priority = byId("priority").value;
    if (priority !== "") args.priority = Number(priority);
    const submission = await callTool("submit_task", args);
    taskId.value = submission.task_id;
    showTask(submission.status);
    byId("task-detail").textContent = "Check status to see the latest state from the worker.";
    showMessage("Task " + submission.task_id + " accepted.");
  });
});

taskId.addEventListener("input", () => {
  showTask();
  byId("task-detail").textContent = "Check status for the entered task ID.";
});

byId("status-form").addEventListener("submit", (event) => {
  event.preventDefault();
  run("Checking task status…", async () => {
    const status = await callTool("get_task_status", { task_id: taskId.value });
    showTask(status.status);
    const updated = status.updated_at ? new Date(status.updated_at).toLocaleString() : "Unavailable";
    byId("task-detail").textContent = "Retries " + status.retry_count + " · Updated " + updated;
    showMessage("Task " + status.task_id + " status retrieved.");
  });
});

byId("refresh-queue").addEventListener("click", () => {
  run("Reading queue metrics…", async () => {
    const metrics = await callTool("get_queue_stats", {});
    showQueue(metrics);
    showMessage("Queue metrics updated.");
  });
});
