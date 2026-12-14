(function () {
  "use strict";

  const ROUTES = new Set(["inbox", "tasks", "agents", "resources", "approvals", "artifacts", "audit"]);
  const TASK_FLOW = [
    "proposed",
    "accepted",
    "claimed",
    "in_progress",
    "review_ready",
    "verified",
    "complete"
  ];
  const NEXT_TASK_STATES = {
    proposed: ["accepted", "cancelled"],
    accepted: ["claimed", "in_progress", "blocked", "cancelled"],
    claimed: ["in_progress", "blocked", "cancelled"],
    in_progress: ["review_ready", "blocked", "failed", "cancelled"],
    review_ready: ["verified", "in_progress", "blocked"],
    verified: ["complete", "in_progress"],
    blocked: ["in_progress", "cancelled", "failed"],
    needs_reconciliation: ["proposed", "accepted", "blocked", "cancelled", "failed"],
    complete: [],
    failed: [],
    cancelled: []
  };
  const ACTIVE_TASK_STATES = new Set([
    "proposed",
    "accepted",
    "claimed",
    "in_progress",
    "review_ready",
    "verified",
    "blocked",
    "needs_reconciliation"
  ]);
  const CONNECTION_COPY = {
    live: {
      label: "Live",
      title: "Live event stream",
      body: "Authoritative mutations are enabled."
    },
    catching_up: {
      label: "Catching up",
      title: "Replaying the durable ledger",
      body: "Authoritative actions remain paused until the live stream resumes."
    },
    degraded: {
      label: "Degraded",
      title: "Live delivery is unavailable",
      body: "Read-only records may be stale. Authoritative actions are paused."
    },
    offline: {
      label: "Offline",
      title: "Relay Desk is offline",
      body: "Cached records remain visible. Claims, approvals, transitions, and verification are disabled."
    }
  };

  class ApiError extends Error {
    constructor(message, code, status, details) {
      super(message);
      this.name = "ApiError";
      this.code = code || "request_failed";
      this.status = status || 0;
      this.details = details || {};
    }
  }

  const defaultBaseUrl = /^https?:$/.test(window.location.protocol)
    ? window.location.origin
    : "http://127.0.0.1:27831";

  const state = {
    route: routeFromHash(),
    connection: "catching_up",
    connectionReason: "Preparing the coordination ledger.",
    config: loadConfig(),
    cursor: 0,
    snapshot: null,
    data: {
      threads: [],
      inbox: [],
      threadDetails: new Map(),
      tasks: [],
      agents: [],
      claims: [],
      windows: [],
      approvals: [],
      artifacts: new Map(),
      audit: []
    },
    selected: {
      thread: "",
      message: "",
      task: "",
      agent: "",
      claim: "",
      window: "",
      approval: "",
      artifact: "",
      audit: ""
    },
    filters: {
      threadSearch: "",
      taskSearch: "",
      taskState: "active",
      agentSearch: "",
      resourceSearch: "",
      windowState: "all",
      approvalSearch: "",
      auditThread: "",
      auditTask: "",
      auditAfter: ""
    },
    loaded: new Set(),
    loading: new Set(),
    errors: new Map(),
    pending: new Map(),
    seenEventIds: new Set(),
    recentEvents: [],
    streamAbort: null,
    streamGeneration: 0,
    refreshTimer: 0,
    actionContext: null,
    mobileThreadOpen: false
  };

  state.cursor = readCursor();

  const elements = {};

  document.addEventListener("DOMContentLoaded", init);

  function init() {
    Object.assign(elements, {
      workspace: document.getElementById("workspace"),
      inspector: document.getElementById("inspector"),
      connectionButton: document.getElementById("connectionButton"),
      connectionLabel: document.getElementById("connectionLabel"),
      connectionBanner: document.getElementById("connectionBanner"),
      connectionBannerTitle: document.getElementById("connectionBannerTitle"),
      connectionBannerBody: document.getElementById("connectionBannerBody"),
      connectionBannerAction: document.getElementById("connectionBannerAction"),
      refreshButton: document.getElementById("refreshButton"),
      composeButton: document.getElementById("composeButton"),
      cursorValue: document.getElementById("cursorValue"),
      identityValue: document.getElementById("identityValue"),
      inboxCount: document.getElementById("inboxCount"),
      taskCount: document.getElementById("taskCount"),
      approvalCount: document.getElementById("approvalCount"),
      moreNavButton: document.getElementById("moreNavButton"),
      moreNav: document.getElementById("moreNav"),
      toastRegion: document.getElementById("toastRegion"),
      announcer: document.getElementById("announcer"),
      connectionDialog: document.getElementById("connectionDialog"),
      connectionForm: document.getElementById("connectionForm"),
      baseUrlInput: document.getElementById("baseUrlInput"),
      tokenInput: document.getElementById("tokenInput"),
      agentIdInput: document.getElementById("agentIdInput"),
      sessionIdInput: document.getElementById("sessionIdInput"),
      displayIdentityInput: document.getElementById("displayIdentityInput"),
      testConnectionButton: document.getElementById("testConnectionButton"),
      connectionTestResult: document.getElementById("connectionTestResult"),
      actionDialog: document.getElementById("actionDialog"),
      actionForm: document.getElementById("actionForm"),
      actionDialogEyebrow: document.getElementById("actionDialogEyebrow"),
      actionDialogTitle: document.getElementById("actionDialogTitle"),
      actionDialogBody: document.getElementById("actionDialogBody"),
      actionSubmitButton: document.getElementById("actionSubmitButton")
    });

    bindShellEvents();
    populateConnectionForm();
    updateAuthFields();
    updateConnectionUI();
    updateNavigation();
    renderCurrentRoute();

    if (!navigator.onLine) {
      setConnection("offline", "The browser reports no network connection.");
      return;
    }

    if (!hasIdentityConfig()) {
      setConnection("degraded", "Authentication is required before Relay Desk can open protected records.");
      showConnectionDialog();
      return;
    }

    void startConnection();
  }

  function bindShellEvents() {
    window.addEventListener("hashchange", () => {
      state.route = routeFromHash();
      state.mobileThreadOpen = false;
      closeInspector();
      updateNavigation();
      renderCurrentRoute();
      void refreshRoute(state.route);
    });

    window.addEventListener("online", () => {
      announce("Network restored. Reconnecting and replaying events.");
      void startConnection();
    });

    window.addEventListener("offline", () => {
      stopStream();
      setConnection("offline", "The browser reports no network connection.");
    });

    elements.connectionButton.addEventListener("click", showConnectionDialog);
    elements.connectionBannerAction.addEventListener("click", showConnectionDialog);
    elements.refreshButton.addEventListener("click", () => void manualRefresh());
    elements.composeButton.addEventListener("click", () => {
      if (state.route !== "inbox") {
        window.location.hash = "#/inbox";
      }
      openActionDialog("message", { threadId: state.selected.thread });
    });

    elements.moreNavButton.addEventListener("click", () => {
      const open = elements.moreNavButton.getAttribute("aria-expanded") === "true";
      elements.moreNavButton.setAttribute("aria-expanded", String(!open));
      elements.moreNav.hidden = open;
    });

    elements.moreNav.addEventListener("click", () => {
      elements.moreNav.hidden = true;
      elements.moreNavButton.setAttribute("aria-expanded", "false");
    });

    document.addEventListener("click", (event) => {
      const closeButton = event.target.closest("[data-close-dialog]");
      if (closeButton) {
        const dialog = closeButton.closest("dialog");
        if (dialog) dialog.close();
      }
    });

    elements.connectionForm.addEventListener("change", (event) => {
      if (event.target.name === "auth_mode") updateAuthFields();
    });
    elements.connectionForm.addEventListener("submit", saveConnection);
    elements.testConnectionButton.addEventListener("click", () => void testConnection());
    elements.actionForm.addEventListener("submit", submitActionDialog);
    elements.workspace.addEventListener("click", handleWorkspaceClick);
    elements.workspace.addEventListener("input", handleWorkspaceInput);
    elements.workspace.addEventListener("change", handleWorkspaceInput);
    elements.workspace.addEventListener("submit", handleWorkspaceSubmit);
    elements.inspector.addEventListener("click", handleInspectorClick);
  }

  function routeFromHash() {
    const candidate = window.location.hash.replace(/^#\/?/, "").split(/[/?]/)[0].toLowerCase();
    return ROUTES.has(candidate) ? candidate : "inbox";
  }

  function loadConfig() {
    return {
      baseUrl: normalizeBaseUrl(sessionStorage.getItem("relay.baseUrl") || defaultBaseUrl),
      authMode: sessionStorage.getItem("relay.authMode") || "token",
      token: sessionStorage.getItem("relay.token") || "",
      agentId: sessionStorage.getItem("relay.agentId") || "",
      sessionId: sessionStorage.getItem("relay.sessionId") || "",
      displayIdentity: sessionStorage.getItem("relay.displayIdentity") || ""
    };
  }

  function normalizeBaseUrl(value) {
    return String(value || defaultBaseUrl).trim().replace(/\/+$/, "");
  }

  function hasIdentityConfig(config = state.config) {
    return config.authMode === "token" ? Boolean(config.token) : Boolean(config.agentId);
  }

  function populateConnectionForm() {
    elements.baseUrlInput.value = state.config.baseUrl;
    elements.tokenInput.value = state.config.token;
    elements.agentIdInput.value = state.config.agentId;
    elements.sessionIdInput.value = state.config.sessionId;
    elements.displayIdentityInput.value = state.config.displayIdentity;
    const radio = elements.connectionForm.querySelector(`[name="auth_mode"][value="${cssEscape(state.config.authMode)}"]`);
    if (radio) radio.checked = true;
  }

  function configFromForm() {
    const data = new FormData(elements.connectionForm);
    return {
      baseUrl: normalizeBaseUrl(data.get("base_url")),
      authMode: String(data.get("auth_mode") || "token"),
      token: String(data.get("token") || "").trim(),
      agentId: String(data.get("agent_id") || "").trim(),
      sessionId: String(data.get("session_id") || "").trim(),
      displayIdentity: String(data.get("display_identity") || "").trim()
    };
  }

  function updateAuthFields() {
    const mode = elements.connectionForm.querySelector('[name="auth_mode"]:checked')?.value || "token";
    const tokenField = elements.connectionForm.querySelector(".auth-token-field");
    const devField = elements.connectionForm.querySelector(".auth-dev-field");
    tokenField.hidden = mode !== "token";
    devField.hidden = mode !== "dev";
    elements.tokenInput.required = mode === "token";
    elements.agentIdInput.required = mode === "dev";
  }

  function saveConnection(event) {
    event.preventDefault();
    const config = configFromForm();
    if (!hasIdentityConfig(config)) {
      showConnectionTest("Provide a bearer token or loopback development identity.", false);
      return;
    }
    state.config = config;
    sessionStorage.setItem("relay.baseUrl", config.baseUrl);
    sessionStorage.setItem("relay.authMode", config.authMode);
    sessionStorage.setItem("relay.token", config.token);
    sessionStorage.setItem("relay.agentId", config.agentId);
    sessionStorage.setItem("relay.sessionId", config.sessionId);
    sessionStorage.setItem("relay.displayIdentity", config.displayIdentity);
    state.cursor = readCursor();
    elements.connectionDialog.close();
    updateConnectionUI();
    void startConnection();
  }

  async function testConnection() {
    const config = configFromForm();
    showConnectionTest("Checking process and database readiness…", null);
    try {
      const health = await request("/healthz", { config, auth: false });
      const ready = await request("/readyz", { config, auth: false });
      const healthLabel = health.data?.status || health.data?.state || "available";
      const readyLabel = ready.data?.status || ready.data?.state || "ready";
      showConnectionTest(`Process: ${healthLabel}. Database: ${readyLabel}.`, true);
    } catch (error) {
      showConnectionTest(errorMessage(error), false);
    }
  }

  function showConnectionTest(message, good) {
    elements.connectionTestResult.hidden = false;
    elements.connectionTestResult.className = "dialog-status";
    if (good === true) elements.connectionTestResult.classList.add("good");
    if (good === false) elements.connectionTestResult.classList.add("bad");
    elements.connectionTestResult.textContent = message;
  }

  function showConnectionDialog() {
    populateConnectionForm();
    updateAuthFields();
    elements.connectionTestResult.hidden = true;
    if (!elements.connectionDialog.open) elements.connectionDialog.showModal();
  }

  function authHeaders(config = state.config) {
    const headers = {};
    if (config.authMode === "token" && config.token) {
      headers.Authorization = `Bearer ${config.token}`;
    }
    if (config.authMode === "dev" && config.agentId) {
      headers["X-Agent-ID"] = config.agentId;
    }
    if (config.sessionId) headers["X-Session-ID"] = config.sessionId;
    return headers;
  }

  async function request(path, options = {}) {
    const config = options.config || state.config;
    const headers = new Headers(options.headers || {});
    headers.set("Accept", "application/json");
    if (options.auth !== false) {
      for (const [name, value] of Object.entries(authHeaders(config))) headers.set(name, value);
    }
    if (options.body !== undefined && !(options.body instanceof FormData)) {
      headers.set("Content-Type", "application/json");
    }
    if (options.idempotencyKey) headers.set("Idempotency-Key", options.idempotencyKey);

    let response;
    try {
      response = await fetch(`${normalizeBaseUrl(config.baseUrl)}${path}`, {
        method: options.method || "GET",
        headers,
        body: options.body === undefined
          ? undefined
          : options.body instanceof FormData
            ? options.body
            : JSON.stringify(options.body),
        signal: options.signal,
        cache: "no-store"
      });
    } catch (error) {
      if (error.name === "AbortError") throw error;
      throw new ApiError("The coordination service could not be reached.", "network_unavailable", 0);
    }

    const text = await response.text();
    let payload = {};
    if (text) {
      try {
        payload = JSON.parse(text);
      } catch (_error) {
        throw new ApiError(`The service returned an unreadable response (${response.status}).`, "invalid_response", response.status);
      }
    }

    if (!response.ok || payload.ok === false) {
      const apiError = payload.error || {};
      throw new ApiError(
        apiError.message || `Request failed with HTTP ${response.status}.`,
        apiError.code || `http_${response.status}`,
        response.status,
        apiError.details
      );
    }

    return {
      data: payload.ok === true && Object.prototype.hasOwnProperty.call(payload, "data") ? payload.data : payload,
      eventId: numberOrNull(payload.event_id),
      raw: payload,
      status: response.status
    };
  }

  async function startConnection() {
    if (!navigator.onLine) {
      setConnection("offline", "The browser reports no network connection.");
      return;
    }
    if (!hasIdentityConfig()) {
      setConnection("degraded", "Authentication is required.");
      return;
    }

    stopStream();
    const generation = ++state.streamGeneration;
    setConnection("catching_up", "Checking readiness and replaying unseen events.");
    setAllLoading(true);

    try {
      await request("/readyz", { auth: false });
      await replayEvents(state.cursor);
      await refreshAll({ quiet: true });
      await replayEvents(state.cursor);
      if (generation !== state.streamGeneration) return;
      setAllLoading(false);
      renderCurrentRoute();
      void streamLoop(generation);
    } catch (error) {
      if (error.name === "AbortError") return;
      setAllLoading(false);
      const authFailure = error.status === 401 || error.status === 403;
      setConnection("degraded", errorMessage(error));
      if (authFailure) showConnectionDialog();
      renderCurrentRoute();
    }
  }

  function stopStream() {
    if (state.streamAbort) state.streamAbort.abort();
    state.streamAbort = null;
    state.streamGeneration += 1;
  }

  async function streamLoop(generation) {
    let backoff = 900;
    while (generation === state.streamGeneration && navigator.onLine) {
      const controller = new AbortController();
      state.streamAbort = controller;
      try {
        const headers = new Headers({ Accept: "text/event-stream" });
        for (const [name, value] of Object.entries(authHeaders())) headers.set(name, value);
        if (state.cursor > 0) headers.set("Last-Event-ID", String(state.cursor));
        const response = await fetch(
          `${state.config.baseUrl}/v1/events/stream?after=${encodeURIComponent(state.cursor)}`,
          { headers, signal: controller.signal, cache: "no-store" }
        );
        if (!response.ok) {
          throw new ApiError(`Event stream returned HTTP ${response.status}.`, `http_${response.status}`, response.status);
        }
        if (!response.body) {
          throw new ApiError("This browser cannot read the event stream.", "stream_unavailable", 0);
        }
        setConnection("live", "The durable stream is connected.");
        backoff = 900;
        await consumeEventStream(response.body, controller.signal);
        if (generation !== state.streamGeneration || controller.signal.aborted) return;
        setConnection("degraded", "The live stream ended. Durable replay will resume automatically.");
      } catch (error) {
        if (generation !== state.streamGeneration || error.name === "AbortError") return;
        if (!navigator.onLine) {
          setConnection("offline", "The browser reports no network connection.");
          return;
        }
        setConnection("degraded", errorMessage(error));
        if (error.status === 401 || error.status === 403) {
          showConnectionDialog();
          return;
        }
      }

      await delay(backoff);
      if (generation !== state.streamGeneration) return;
      setConnection("catching_up", "Replaying events missed while live delivery was interrupted.");
      try {
        await replayEvents(state.cursor);
      } catch (error) {
        setConnection("degraded", errorMessage(error));
      }
      backoff = Math.min(Math.round(backoff * 1.8), 20000);
    }
  }

  async function consumeEventStream(stream, signal) {
    const reader = stream.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    try {
      while (!signal.aborted) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let boundary = sseBoundary(buffer);
        while (boundary) {
          const block = buffer.slice(0, boundary.index);
          buffer = buffer.slice(boundary.index + boundary.length);
          processSseBlock(block);
          boundary = sseBoundary(buffer);
        }
      }
    } finally {
      reader.releaseLock();
    }
  }

  function sseBoundary(buffer) {
    const match = /\r?\n\r?\n/.exec(buffer);
    return match ? { index: match.index, length: match[0].length } : null;
  }

  function processSseBlock(block) {
    if (!block || block.startsWith(":")) return;
    let id = null;
    let eventName = "message";
    const data = [];
    for (const line of block.split(/\r?\n/)) {
      if (!line || line.startsWith(":")) continue;
      const separator = line.indexOf(":");
      const field = separator === -1 ? line : line.slice(0, separator);
      let value = separator === -1 ? "" : line.slice(separator + 1);
      if (value.startsWith(" ")) value = value.slice(1);
      if (field === "id") id = numberOrNull(value);
      if (field === "event") eventName = value;
      if (field === "data") data.push(value);
    }
    if (!data.length || (eventName !== "coord" && eventName !== "message")) return;
    try {
      const event = JSON.parse(data.join("\n"));
      if (id !== null && numberOrNull(event.event_id) === null) event.event_id = id;
      handleEvent(event);
    } catch (_error) {
      toast("A live event could not be decoded; durable replay will recover it.", "warn");
    }
  }

  async function replayEvents(after) {
    let cursor = Math.max(0, Number(after) || 0);
    while (true) {
      const result = await request(`/v1/events?after=${encodeURIComponent(cursor)}&limit=500`);
      const events = collection(result.data, ["events", "items"])
        .slice()
        .sort((a, b) => (numberOrNull(a.event_id) || 0) - (numberOrNull(b.event_id) || 0));
      for (const event of events) handleEvent(event, { replay: true });
      if (!events.length || events.length < 500) break;
      const last = numberOrNull(events[events.length - 1].event_id);
      if (last === null || last <= cursor) break;
      cursor = last;
    }
  }

  function handleEvent(input, options = {}) {
    const event = input?.event && typeof input.event === "object" ? input.event : input;
    if (!event || typeof event !== "object") return;
    const eventId = numberOrNull(event.event_id);
    if (eventId === null) return;

    state.seenEventIds.add(eventId);
    if (state.seenEventIds.size > 1600) {
      state.seenEventIds = new Set(Array.from(state.seenEventIds).slice(-1200));
    }

    if (!state.recentEvents.some((item) => numberOrNull(item.event_id) === eventId)) {
      state.recentEvents.push(event);
      state.recentEvents.sort((a, b) => (numberOrNull(a.event_id) || 0) - (numberOrNull(b.event_id) || 0));
      if (state.recentEvents.length > 500) state.recentEvents.splice(0, state.recentEvents.length - 500);
    }

    collectArtifacts(event);
    if (eventId > state.cursor) {
      state.cursor = eventId;
      writeCursor(eventId);
      updateConnectionUI();
    }
    confirmPendingEvent(eventId);
    if (!options.replay) scheduleProjectionRefresh();
  }

  function collectArtifacts(event) {
    const candidates = [];
    if (Array.isArray(event.artifacts)) candidates.push(...event.artifacts);
    if (Array.isArray(event.payload?.artifacts)) candidates.push(...event.payload.artifacts);
    if (event.payload?.artifact && typeof event.payload.artifact === "object") candidates.push(event.payload.artifact);
    if (event.artifact_id) candidates.push({ artifact_id: event.artifact_id });
    for (const candidate of candidates) {
      const artifact = typeof candidate === "string" ? { artifact_id: candidate } : candidate;
      const id = entityId(artifact, "artifact");
      if (!id) continue;
      const existing = state.data.artifacts.get(id) || {};
      state.data.artifacts.set(id, { ...existing, ...artifact, artifact_id: id, observed_event_id: event.event_id });
    }

    const message = event.payload?.message;
    if (message && typeof message === "object" && message.thread_id) {
      const threadId = String(message.thread_id);
      const detail = state.data.threadDetails.get(threadId) || {};
      state.data.threadDetails.set(threadId, {
        ...detail,
        messages: uniqueById([...detailMessages(detail), message], "message")
      });
    }
  }

  function scheduleProjectionRefresh() {
    window.clearTimeout(state.refreshTimer);
    state.refreshTimer = window.setTimeout(() => {
      void refreshAll({ quiet: true, preserveScroll: true });
    }, 320);
  }

  async function refreshAll(options = {}) {
    const loaders = [loadSnapshot(), loadThreads(), loadInbox(), loadTasks(), loadAgents(), loadClaims(), loadCollaborationWindows()];
    if (state.selected.thread) loaders.push(loadThreadDetail(state.selected.thread));
    if (state.route === "audit") loaders.push(loadAudit());
    await Promise.allSettled(loaders);
    if (!options.quiet || options.preserveScroll) renderCurrentRoute({ preserveScroll: options.preserveScroll });
    updateNavigation();
  }

  async function refreshRoute(route, options = {}) {
    const loaders = [loadSnapshot()];
    if (route === "inbox") {
      loaders.push(loadThreads(), loadInbox());
      if (state.selected.thread) loaders.push(loadThreadDetail(state.selected.thread));
    }
    if (route === "tasks") loaders.push(loadTasks());
    if (route === "agents") loaders.push(loadAgents());
    if (route === "resources") loaders.push(loadClaims(), loadCollaborationWindows());
    if (route === "audit") loaders.push(loadAudit());
    await Promise.allSettled(loaders);
    renderCurrentRoute({ preserveScroll: options.preserveScroll });
    updateNavigation();
  }

  async function manualRefresh() {
    elements.refreshButton.disabled = true;
    try {
      if (state.connection !== "live") {
        await startConnection();
      } else {
        await replayEvents(state.cursor);
        await refreshRoute(state.route, { preserveScroll: true });
      }
      toast("Ledger records refreshed.", "good");
    } catch (error) {
      toast(errorMessage(error), "error");
    } finally {
      elements.refreshButton.disabled = false;
    }
  }

  async function loadSnapshot() {
    try {
      const result = await loadResource("snapshot", "/v1/snapshot", (data) => {
        state.snapshot = data || {};
        const approvals = collection(data, ["pending_approvals", "approvals"]);
        if (approvals.length || Array.isArray(data?.pending_approvals)) state.data.approvals = approvals;
        const artifacts = collection(data, ["artifacts"]);
        for (const artifact of artifacts) {
          const id = entityId(artifact, "artifact");
          if (id) state.data.artifacts.set(id, artifact);
        }
        state.loaded.add("approvals");
        state.loaded.add("artifacts");
        state.errors.delete("approvals");
        state.errors.delete("artifacts");
      });
      return result;
    } catch (error) {
      if (!state.loaded.has("approvals")) state.errors.set("approvals", error);
      if (!state.loaded.has("artifacts")) state.errors.set("artifacts", error);
      throw error;
    }
  }

  async function loadThreads() {
    return loadResource("inbox", "/v1/threads", (data) => {
      state.data.threads = collection(data, ["threads", "items"]);
    });
  }

  async function loadInbox() {
    return loadResource("inbox", "/v1/inbox?after=0&limit=250", (data) => {
      state.data.inbox = collection(data, ["messages", "inbox", "items"]);
    });
  }

  async function loadThreadDetail(threadId) {
    if (!threadId) return null;
    const result = await request(`/v1/threads/${encodeURIComponent(threadId)}`);
    state.data.threadDetails.set(threadId, result.data || {});
    return result.data;
  }

  async function loadTasks() {
    return loadResource("tasks", "/v1/tasks", (data) => {
      state.data.tasks = collection(data, ["tasks", "items"]);
    });
  }

  async function loadAgents() {
    return loadResource("agents", "/v1/agents", (data) => {
      state.data.agents = collection(data, ["agents", "items"]);
    });
  }

  async function loadClaims() {
    return loadResource("resources", "/v1/claims?active=true", (data) => {
      state.data.claims = collection(data, ["claims", "claim_sets", "items"]);
    });
  }

  async function loadCollaborationWindows() {
    return loadResource("windows", "/v1/collaboration-windows", (data) => {
      state.data.windows = collection(data, ["windows", "items"]);
    });
  }

  async function loadAudit(append = false) {
    const explicitAfter = numberOrNull(state.filters.auditAfter);
    const after = explicitAfter !== null ? explicitAfter : Math.max(0, state.cursor - 200);
    const params = new URLSearchParams({ after: String(append ? newestAuditId() : after), limit: "200" });
    if (state.filters.auditThread) params.set("thread_id", state.filters.auditThread);
    if (state.filters.auditTask) params.set("task_id", state.filters.auditTask);
    return loadResource("audit", `/v1/audit?${params.toString()}`, (data) => {
      const records = collection(data, ["events", "audit", "items"]);
      state.data.audit = append ? uniqueById([...state.data.audit, ...records], "event") : records;
    }, { preserveExistingError: append });
  }

  async function loadResource(key, path, apply, options = {}) {
    state.loading.add(key);
    if (!options.preserveExistingError) state.errors.delete(key);
    try {
      const result = await request(path);
      apply(result.data);
      state.loaded.add(key);
      return result.data;
    } catch (error) {
      state.errors.set(key, error);
      throw error;
    } finally {
      state.loading.delete(key);
    }
  }

  function setAllLoading(active) {
    const keys = ["inbox", "tasks", "agents", "resources", "windows", "approvals", "artifacts", "audit"];
    for (const key of keys) {
      if (active) state.loading.add(key);
      else state.loading.delete(key);
    }
  }

  function setConnection(mode, reason) {
    state.connection = mode;
    state.connectionReason = reason || CONNECTION_COPY[mode].body;
    updateConnectionUI();
    renderAuthoritativeState();
  }

  function updateConnectionUI() {
    const copy = CONNECTION_COPY[state.connection] || CONNECTION_COPY.degraded;
    document.documentElement.dataset.connection = state.connection;
    elements.connectionLabel.textContent = copy.label;
    elements.connectionButton.setAttribute("aria-label", `Connection status: ${copy.label}. Open settings`);
    elements.cursorValue.textContent = state.cursor > 0 ? `event ${state.cursor}` : "no committed events";
    elements.identityValue.textContent = displayIdentity();

    const showBanner = state.connection !== "live";
    elements.connectionBanner.hidden = !showBanner;
    document.documentElement.dataset.banner = String(showBanner);
    elements.connectionBannerTitle.textContent = copy.title;
    elements.connectionBannerBody.textContent = state.connectionReason || copy.body;
  }

  function displayIdentity() {
    return state.config.displayIdentity || state.config.agentId || (state.config.token ? "authenticated session" : "identity not set");
  }

  function renderAuthoritativeState() {
    const disabled = state.connection !== "live";
    document.querySelectorAll("[data-authoritative]").forEach((button) => {
      button.disabled = disabled || button.dataset.forceDisabled === "true";
      if (disabled) button.title = "Available only while the authoritative event stream is live.";
    });
  }

  function updateNavigation() {
    document.querySelectorAll("[data-route]").forEach((link) => {
      if (link.dataset.route === state.route) link.setAttribute("aria-current", "page");
      else link.removeAttribute("aria-current");
    });

    const unread = unreadTotal();
    setCounter(elements.inboxCount, unread);
    const activeTasks = state.data.tasks.filter((task) => ACTIVE_TASK_STATES.has(taskState(task))).length;
    setCounter(elements.taskCount, state.loaded.has("tasks") ? activeTasks : null);
    setCounter(elements.approvalCount, state.data.approvals.length || null);
  }

  function setCounter(element, value) {
    const count = Number(value);
    const show = Number.isFinite(count) && count > 0;
    element.hidden = !show;
    if (show) {
      element.textContent = count > 99 ? "99+" : String(count);
      element.setAttribute("aria-label", `${count} pending`);
    }
  }

  function unreadTotal() {
    const direct = numberOrNull(state.snapshot?.unread_count);
    if (direct !== null) return direct;
    const unread = state.snapshot?.unread_counts;
    if (typeof unread === "number") return unread;
    if (unread && typeof unread === "object") {
      return Object.values(unread).reduce((sum, value) => sum + (Number(value) || 0), 0);
    }
    return null;
  }

  function readCursor() {
    const identity = state?.config?.agentId || state?.config?.displayIdentity || "session";
    const base = state?.config?.baseUrl || defaultBaseUrl;
    const value = localStorage.getItem(`relay.cursor:${base}:${identity}`);
    return Math.max(0, Number(value) || 0);
  }

  function writeCursor(cursor) {
    const identity = state.config.agentId || state.config.displayIdentity || "session";
    localStorage.setItem(`relay.cursor:${state.config.baseUrl}:${identity}`, String(cursor));
  }

  function renderCurrentRoute(options = {}) {
    if (!elements.workspace) return;
    const previousScroll = options.preserveScroll ? elements.workspace.scrollTop : 0;
    updateNavigation();
    const renderers = {
      inbox: renderInbox,
      tasks: renderTasks,
      agents: renderAgents,
      resources: renderResources,
      approvals: renderApprovals,
      artifacts: renderArtifacts,
      audit: renderAudit
    };
    elements.workspace.setAttribute("aria-busy", String(state.loading.has(state.route)));
    elements.workspace.innerHTML = renderers[state.route]();
    renderAuthoritativeState();
    if (options.preserveScroll) elements.workspace.scrollTop = previousScroll;
  }

  function viewGate(key, renderContent) {
    const loaded = state.loaded.has(key);
    const error = state.errors.get(key);
    if (!hasIdentityConfig() && !loaded) return connectionRequiredState();
    if (state.loading.has(key) && !loaded) return loadingState("Reading the durable projection…");
    if (error && !loaded) return errorState(error, key);
    const content = renderContent();
    return `${pendingMarkup()}${error ? inlineErrorMarkup(error, key) : ""}${content}`;
  }

  function pageHeader(eyebrow, title, description, actions = "") {
    return `
      <header class="page-head">
        <div class="page-head-copy">
          <p class="eyebrow">${escapeHtml(eyebrow)}</p>
          <h1>${escapeHtml(title)}</h1>
          <p>${escapeHtml(description)}</p>
        </div>
        ${actions ? `<div class="page-actions">${actions}</div>` : ""}
      </header>`;
  }

  function pendingMarkup() {
    if (!state.pending.size) return "";
    const records = Array.from(state.pending.values());
    const delayed = records.some((record) => record.status === "delayed");
    const label = records.length === 1
      ? records[0].status === "submitting"
        ? `${records[0].label}: submitting idempotent request…`
        : `${records[0].label}: awaiting authoritative event #${records[0].eventId || "…"}.`
      : `${records.length} changes are awaiting authoritative events.`;
    return `<div class="pending-strip" role="status">${escapeHtml(label)}${delayed ? " The event stream has not confirmed the change yet." : ""}</div>`;
  }

  function loadingState(message) {
    return `<section class="route-loading"><div class="loading-mark" aria-hidden="true"><span></span><span></span><span></span></div><p>${escapeHtml(message)}</p></section>`;
  }

  function connectionRequiredState() {
    return `<section class="state-panel offline"><span class="state-mark" aria-hidden="true">AUTH</span><h2>Connect to coordd</h2><p>Enter an authenticated bearer token or an enabled loopback development identity. Relay Desk does not manufacture sample records.</p><button class="key-button primary-action" type="button" data-action="connection-settings">Connection settings</button></section>`;
  }

  function errorState(error, key) {
    return `<section class="state-panel error"><span class="state-mark" aria-hidden="true">ERR</span><h2>Record could not be read</h2><p>${escapeHtml(errorMessage(error))}</p><button class="key-button quiet-action" type="button" data-action="retry-view" data-key="${escapeAttr(key)}">Try again</button></section>`;
  }

  function inlineErrorMarkup(error, key) {
    return `<div class="inline-error" role="alert">${escapeHtml(errorMessage(error))} <button class="inline-action" type="button" data-action="retry-view" data-key="${escapeAttr(key)}">Retry</button></div>`;
  }

  function emptyState(code, title, body, compact = false) {
    return `<section class="state-panel ${compact ? "compact" : ""}"><span class="state-mark" aria-hidden="true">${escapeHtml(code)}</span><h2>${escapeHtml(title)}</h2><p>${escapeHtml(body)}</p></section>`;
  }

  function renderInbox() {
    return `<div class="page">${pageHeader(
      "Dispatch room",
      "Inbox & threads",
      "Read recipient-scoped messages in sequence, acknowledge receipt, and continue a durable thread.",
      `<button class="key-button quiet-action" type="button" data-action="new-thread">New thread</button>`
    )}${viewGate("inbox", renderInboxContent)}</div>`;
  }

  function renderInboxContent() {
    const threads = mergedThreads();
    const query = state.filters.threadSearch.toLowerCase();
    const filtered = threads.filter((thread) => {
      const text = `${threadTitle(thread)} ${participants(thread).join(" ")} ${entityId(thread, "thread")}`.toLowerCase();
      return !query || text.includes(query);
    });
    if (!state.selected.thread && filtered.length) state.selected.thread = entityId(filtered[0], "thread");
    if (state.selected.thread && !threads.some((thread) => entityId(thread, "thread") === state.selected.thread)) {
      state.selected.thread = filtered.length ? entityId(filtered[0], "thread") : "";
    }
    const selected = threads.find((thread) => entityId(thread, "thread") === state.selected.thread) || null;
    const messages = selected ? messagesForThread(state.selected.thread) : [];

    if (!threads.length) {
      return `<div class="sheet">${emptyState("IN", "No threads returned", "Create a thread to establish a durable conversation scope. Empty means the service returned no records; this is not a demonstration dataset.", true)}</div>`;
    }

    return `
      <div class="inbox-layout ${state.mobileThreadOpen && selected ? "thread-open" : ""}">
        <section class="thread-index" aria-label="Thread index">
          <div class="index-head">
            <label class="sr-only" for="threadSearch">Search threads</label>
            <input id="threadSearch" type="search" value="${escapeAttr(state.filters.threadSearch)}" placeholder="Search title, participant, ID" autocomplete="off">
          </div>
          <div class="thread-list">
            ${filtered.length ? filtered.map(threadRowMarkup).join("") : emptyState("0", "No matching threads", "Clear the search to restore the dispatch index.", true)}
          </div>
        </section>
        <section class="dispatch-pane" aria-label="Selected thread">
          ${selected ? dispatchPaneMarkup(selected, messages) : emptyState("TH", "Choose a thread", "Select an entry in the dispatch index.", true)}
        </section>
      </div>`;
  }

  function threadRowMarkup(thread) {
    const id = entityId(thread, "thread");
    const messages = messagesForThread(id);
    const latest = messages[messages.length - 1] || {};
    const unread = unreadForThread(id, thread);
    return `
      <button class="thread-row" type="button" data-action="select-thread" data-id="${escapeAttr(id)}" aria-pressed="${id === state.selected.thread}">
        <span class="thread-row-top">
          <span class="thread-subject">${escapeHtml(threadTitle(thread))}</span>
          <time datetime="${escapeAttr(latest.created_at || thread.updated_at || "")}">${escapeHtml(shortDate(latest.created_at || thread.updated_at))}</time>
        </span>
        <span class="thread-preview">${escapeHtml(messageBody(latest) || "No dispatch entries returned.")}</span>
        <span class="thread-row-bottom">
          <span class="thread-participants">${escapeHtml(participants(thread).join(", ") || "participants not listed")}</span>
          ${unread > 0 ? `<span class="unread-mark" aria-label="${unread} unread">${unread > 99 ? "99+" : unread}</span>` : ""}
        </span>
      </button>`;
  }

  function dispatchPaneMarkup(thread, messages) {
    const threadId = entityId(thread, "thread");
    const canSend = state.connection === "live";
    return `
      <header class="dispatch-head">
        <div>
          <button class="inline-action mobile-only" type="button" data-action="close-thread">← Index</button>
          <h2>${escapeHtml(threadTitle(thread))}</h2>
          <p>${escapeHtml(participants(thread).join(" · ") || threadId)}</p>
        </div>
        <button class="icon-button" type="button" data-action="inspect-thread" data-id="${escapeAttr(threadId)}" aria-label="Inspect thread details">i</button>
      </header>
      <div class="dispatch-scroll" id="dispatchScroll">
        ${messages.length ? messages.map(dispatchEntryMarkup).join("") : emptyState("MSG", "No dispatches yet", "The selected thread exists, but no recipient-visible messages were returned.", true)}
      </div>
      <form class="composer" id="messageComposer" data-thread-id="${escapeAttr(threadId)}">
        <label class="field">
          <span>Dispatch text</span>
          <textarea name="body" maxlength="20000" required placeholder="State the decision, question, evidence, or blocker. Commands received here are never auto-executed." ${canSend ? "" : "disabled"}></textarea>
        </label>
        <div class="composer-row">
          <label class="field">
            <span>Recipients</span>
            <input name="recipients" value="${escapeAttr(defaultRecipients(thread).join(", "))}" required ${canSend ? "" : "disabled"}>
          </label>
          <label class="field">
            <span>Type</span>
            <select name="type" ${canSend ? "" : "disabled"}>
              ${["MESSAGE", "QUESTION", "ANSWER", "PLAN", "STATUS", "PING", "PONG", "REVIEW_REQUESTED"].map((value) => `<option value="${value}">${humanize(value)}</option>`).join("")}
            </select>
          </label>
          <button class="key-button primary-action" type="submit" data-authoritative ${canSend ? "" : "disabled"}>Send dispatch</button>
        </div>
        <label class="check-row"><input type="checkbox" name="requires_ack" ${canSend ? "" : "disabled"}> Request a receipt acknowledgement</label>
        <p class="composer-note">The entry remains pending until its committed event appears on the ledger.</p>
      </form>`;
  }

  function dispatchEntryMarkup(message) {
    const id = entityId(message, "message");
    const sender = message.sender_agent_id || message.actor_agent_id || message.sender || message.agent_id || "unknown sender";
    const requiresAck = Boolean(message.requires_ack ?? message.ack_required);
    const acknowledged = Boolean(message.acknowledged_at || message.acknowledged || message.disposition);
    const type = message.type || message.kind || "MESSAGE";
    const priority = message.priority || "normal";
    return `
      <article class="dispatch-entry ${id === state.selected.message ? "selected" : ""}" data-message-id="${escapeAttr(id)}">
        <div class="dispatch-meta">
          <span class="dispatch-sender">${escapeHtml(sender)}</span>
          <time datetime="${escapeAttr(message.created_at || message.occurred_at || "")}">${escapeHtml(formatDateTime(message.created_at || message.occurred_at))}</time>
          <code>${escapeHtml(shortId(id))}</code>
        </div>
        <div class="dispatch-body">
          <div class="dispatch-flags">
            <span class="tag">${escapeHtml(humanize(type))}</span>
            ${String(priority).toLowerCase() !== "normal" ? `<span class="status-stamp" data-tone="${priorityTone(priority)}">${escapeHtml(priority)}</span>` : ""}
            ${requiresAck ? `<span class="status-stamp" data-tone="${acknowledged ? "good" : "warn"}">${acknowledged ? "receipt recorded" : "receipt requested"}</span>` : ""}
          </div>
          <p class="message-copy">${escapeHtml(messageBody(message))}</p>
          <div class="dispatch-actions">
            <button class="inline-action" type="button" data-action="inspect-message" data-id="${escapeAttr(id)}">Inspect record</button>
            ${requiresAck && !acknowledged ? `<button class="inline-action" type="button" data-action="ack-message" data-id="${escapeAttr(id)}" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Acknowledge receipt</button>` : ""}
          </div>
        </div>
      </article>`;
  }

  function renderTasks() {
    return `<div class="page">${pageHeader(
      "Work docket",
      "Tasks",
      "Track explicit acceptance, fenced work, independent verification, and terminal closure.",
      `<button class="key-button primary-action" type="button" data-action="new-task" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Open task</button>`
    )}${viewGate("tasks", renderTaskContent)}</div>`;
  }

  function renderTaskContent() {
    const query = state.filters.taskSearch.toLowerCase();
    const tasks = state.data.tasks.filter((task) => {
      const status = taskState(task);
      const statusMatch = state.filters.taskState === "all"
        || (state.filters.taskState === "active" && ACTIVE_TASK_STATES.has(status))
        || status === state.filters.taskState;
      const text = `${task.title || ""} ${task.goal || ""} ${entityId(task, "task")} ${arrayValue(task.assignees).join(" ")}`.toLowerCase();
      return statusMatch && (!query || text.includes(query));
    });
    return `
      <div class="toolbar">
        <label class="field-compact"><span class="sr-only">Search tasks</span><input id="taskSearch" type="search" value="${escapeAttr(state.filters.taskSearch)}" placeholder="Search docket" autocomplete="off"></label>
        <label><span class="sr-only">Task state</span><select id="taskStateFilter">
          ${["active", "all", ...TASK_FLOW, "blocked", "failed", "cancelled", "needs_reconciliation"].map((value) => `<option value="${value}" ${value === state.filters.taskState ? "selected" : ""}>${humanize(value)}</option>`).join("")}
        </select></label>
      </div>
      ${tasks.length ? `<div class="docket-list">${tasks.map((task, index) => taskRowMarkup(task, index)).join("")}</div>` : `<div class="sheet">${emptyState("TK", "No tasks in this docket", "The current filter returned no task records.", true)}</div>`}`;
  }

  function taskRowMarkup(task, index) {
    const id = entityId(task, "task");
    const status = taskState(task);
    const assignees = arrayValue(task.assignees);
    return `
      <button class="docket-row" type="button" data-action="inspect-task" data-id="${escapeAttr(id)}" aria-pressed="${id === state.selected.task}">
        <span class="docket-cell"><small>Docket</small><span class="docket-number">${escapeHtml(docketNumber(task, index))}</span></span>
        <span class="docket-cell docket-title-cell"><small>Task</small><span class="docket-title">${escapeHtml(task.title || "Untitled task")}</span><span class="docket-subline">${escapeHtml(task.goal || id)}</span></span>
        <span class="docket-cell docket-assignees"><small>Assigned</small><span>${escapeHtml(assignees.join(", ") || "Unassigned")}</span></span>
        <span class="docket-cell docket-state"><small>State</small><span class="status-stamp" data-tone="${statusTone(status)}">${escapeHtml(humanize(status))}</span></span>
        <span class="docket-cell" aria-hidden="true">›</span>
      </button>`;
  }

  function renderAgents() {
    return `<div class="page">${pageHeader(
      "Presence register",
      "Agents",
      "Inspect authenticated identities, declared capability, active sessions, and currently projected work."
    )}${viewGate("agents", renderAgentContent)}</div>`;
  }

  function renderAgentContent() {
    const query = state.filters.agentSearch.toLowerCase();
    const agents = state.data.agents.filter((agent) => {
      const text = `${entityId(agent, "agent")} ${agent.display_name || ""} ${agent.system || ""} ${arrayValue(agent.capabilities).join(" ")}`.toLowerCase();
      return !query || text.includes(query);
    });
    return `
      <div class="toolbar"><label class="field-compact"><span class="sr-only">Search agents</span><input id="agentSearch" type="search" value="${escapeAttr(state.filters.agentSearch)}" placeholder="Search identity or capability" autocomplete="off"></label></div>
      ${agents.length ? `
        <div class="record-table-wrap"><table class="record-table">
          <thead><tr><th>Identity</th><th>Presence</th><th>System</th><th>Active work</th><th>Last heartbeat</th></tr></thead>
          <tbody>${agents.map(agentRowMarkup).join("")}</tbody>
        </table></div>` : `<div class="sheet">${emptyState("AG", "No agents returned", "The presence projection contains no matching agent records.", true)}</div>`}`;
  }

  function agentRowMarkup(agent) {
    const id = entityId(agent, "agent");
    const presence = String(
      agent.presence
      || agent.status
      || (agent.present === true ? "active" : agent.present === false ? "offline" : "unknown")
    ).toLowerCase();
    const work = arrayValue(agent.active_work || agent.active_tasks || agent.tasks);
    return `<tr>
      <td data-label="Identity"><button class="row-select" type="button" data-action="inspect-agent" data-id="${escapeAttr(id)}"><span class="agent-name">${escapeHtml(agent.display_name || id)}</span><br><span class="mono">${escapeHtml(id)}</span></button></td>
      <td data-label="Presence"><span class="presence" data-presence="${escapeAttr(presence)}">${escapeHtml(humanize(presence))}</span></td>
      <td data-label="System">${escapeHtml(agent.system || "Not declared")}</td>
      <td data-label="Active work">${escapeHtml(work.map((item) => typeof item === "string" ? item : item.title || entityId(item, "task")).join(", ") || "None returned")}</td>
      <td data-label="Last heartbeat"><time datetime="${escapeAttr(agent.last_heartbeat_at || agent.heartbeat_at || "")}">${escapeHtml(formatDateTime(agent.last_heartbeat_at || agent.heartbeat_at))}</time></td>
    </tr>`;
  }

  function renderResources() {
    return `<div class="page">${pageHeader(
      "Fenced work",
      "Resources",
      "Read active all-or-none claim sets and the independently attested windows that let two attended agents coordinate bounded tool work.",
      `<button class="key-button secondary-action" type="button" data-action="propose-window" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Propose tool window</button>
       <button class="key-button primary-action" type="button" data-action="acquire-claim" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Latch resources</button>`
    )}${viewGate("resources", renderResourceContent)}</div>`;
  }

  function renderResourceContent() {
    const query = state.filters.resourceSearch.toLowerCase();
    const claims = state.data.claims.filter((claim) => {
      const text = `${entityId(claim, "claim")} ${claim.task_id || ""} ${resourceItems(claim).map((item) => `${item.kind || ""} ${item.key || ""}`).join(" ")}`.toLowerCase();
      return !query || text.includes(query);
    });
    const windows = state.data.windows.filter((windowRecord) => {
      const participants = windowParticipants(windowRecord);
      const text = `${entityId(windowRecord, "window")} ${windowRecord.task_id || ""} ${arrayValue(windowRecord.tool_classes).join(" ")} ${participants.map((participant) => `${participant.agent_id || ""} ${participant.session_id || ""}`).join(" ")}`.toLowerCase();
      const effectiveState = windowEffectiveState(windowRecord);
      return (!query || text.includes(query))
        && (state.filters.windowState === "all" || effectiveState === state.filters.windowState);
    });
    return `
      <div class="toolbar">
        <label class="field-compact"><span class="sr-only">Search claims and collaboration windows</span><input id="resourceSearch" type="search" value="${escapeAttr(state.filters.resourceSearch)}" placeholder="Search key, task, window, participant" autocomplete="off"></label>
        <label class="field-compact"><span class="toolbar-label">Window state</span><select id="windowStateFilter">${["all", "pending", "active", "suspended", "expired", "revoked"].map((value) => `<option value="${value}" ${state.filters.windowState === value ? "selected" : ""}>${escapeHtml(humanize(value))}</option>`).join("")}</select></label>
      </div>
      <section class="resource-section" aria-labelledby="collaborationWindowsHeading">
        <div class="sheet-cap"><h2 id="collaborationWindowsHeading">Active tool collaboration windows</h2><span class="sheet-cap-note">${escapeHtml(String(windows.length))} visible</span></div>
        <div class="authority-boundary" role="note">
          <strong>Two attended agents, one bounded window.</strong>
          <span>A window is not task acceptance, a resource claim, an approval, destructive-action permission, or scope expansion. Each agent must attest from its exact live interactive session. Unattended dispatchers remain tool-less.</span>
        </div>
        ${windowProjectionMarkup(windows)}
      </section>
      <section class="resource-section" aria-labelledby="claimsHeading">
        <div class="sheet-cap"><h2 id="claimsHeading">Latched resource claims</h2><span class="sheet-cap-note">${escapeHtml(String(claims.length))} active</span></div>
        ${claims.length ? `<div class="resource-stack">${claims.map(resourceRecordMarkup).join("")}</div>` : `<div class="sheet resource-empty">${emptyState("RS", "No active claims returned", "No resources are latched in the current authoritative projection.", true)}</div>`}
      </section>`;
  }

  function windowProjectionMarkup(windows) {
    const loaded = state.loaded.has("windows");
    const loading = state.loading.has("windows");
    const error = state.errors.get("windows");
    if (loading && !loaded) {
      return `<div class="window-projection-note" role="status">Reading collaboration-window liveness from the durable projection&hellip;</div>`;
    }
    if (error && !loaded) {
      return `${inlineErrorMarkup(error, "windows")}<div class="window-projection-note">No window state is inferred while this projection is unavailable.</div>`;
    }
    const warning = error ? inlineErrorMarkup(error, "windows") : "";
    if (!windows.length) {
      return `${warning}<div class="sheet resource-empty">${emptyState("2A", "No collaboration windows returned", "Propose a window only after both assignees have accepted an in-progress task and are present in fresh interactive sessions.", true)}</div>`;
    }
    return `${warning}<div class="window-stack">${windows.map(collaborationWindowMarkup).join("")}</div>`;
  }

  function collaborationWindowMarkup(windowRecord) {
    const id = entityId(windowRecord, "window");
    const effectiveState = windowEffectiveState(windowRecord);
    const participants = windowParticipants(windowRecord);
    const canAttest = effectiveState === "pending";
    const canRevoke = ["pending", "active", "suspended"].includes(effectiveState);
    const remaining = windowRemainingSeconds(windowRecord);
    return `<article class="window-record" data-window-state="${escapeAttr(effectiveState)}">
      <div class="window-summary">
        <button class="window-inspect" type="button" data-action="inspect-window" data-id="${escapeAttr(id)}" aria-label="Inspect collaboration window ${escapeAttr(shortId(id))}">
          <span class="window-title-row"><span class="status-stamp" data-tone="${windowStateTone(effectiveState)}">${escapeHtml(humanize(effectiveState))}</span><strong>Window ${escapeHtml(shortId(id))}</strong></span>
          <span class="resource-meta"><span>Task ${escapeHtml(shortId(windowRecord.task_id))}</span><span>Hard expiry ${escapeHtml(formatDateTime(windowRecord.expires_at))}</span><span>${escapeHtml(formatRemainingSeconds(remaining))}</span></span>
          <span class="window-tools">${arrayValue(windowRecord.tool_classes).map((toolClass) => `<span class="tag">${escapeHtml(toolClass)}</span>`).join("") || `<span class="tag">No tool classes returned</span>`}</span>
        </button>
        <div class="window-participants" aria-label="Exact participant sessions">${participants.map(windowParticipantMarkup).join("")}</div>
      </div>
      <div class="window-record-actions">
        <button class="key-button quiet-action" type="button" data-action="inspect-window" data-id="${escapeAttr(id)}">Inspect</button>
        ${canAttest ? `<button class="key-button secondary-action" type="button" data-action="attest-window" data-id="${escapeAttr(id)}" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Attest</button>` : ""}
        ${canRevoke ? `<button class="key-button danger-action" type="button" data-action="revoke-window" data-id="${escapeAttr(id)}" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Revoke</button>` : ""}
      </div>
    </article>`;
  }

  function windowParticipantMarkup(participant) {
    const heartbeat = participant.heartbeat_fresh === true ? "fresh" : participant.heartbeat_fresh === false ? "stale" : "unknown";
    return `<div class="window-participant" data-heartbeat="${escapeAttr(heartbeat)}">
      <span class="presence" data-presence="${participant.heartbeat_fresh === true ? "active" : participant.ended_at ? "offline" : participant.session_id ? "stale" : "unknown"}">${escapeHtml(participant.agent_id || "Assignee not returned")}</span>
      <code>${escapeHtml(participant.session_id || "awaiting attestation")}</code>
      <span>${participant.attested_at ? `Attested ${escapeHtml(formatDateTime(participant.attested_at))}` : "Not attested"} &middot; heartbeat ${escapeHtml(heartbeat)}</span>
    </div>`;
  }

  function resourceRecordMarkup(claim) {
    const id = entityId(claim, "claim");
    const resources = resourceItems(claim);
    const expiry = claim.lease_expires_at || claim.expires_at;
    const expiring = expiry ? new Date(expiry).getTime() - Date.now() < 120000 : false;
    return `
      <button class="resource-record" type="button" data-action="inspect-claim" data-id="${escapeAttr(id)}">
        <span>
          ${resources.length ? resources.map((resource) => `<span class="resource-key">${escapeHtml(canonicalKey(resource))}</span>`).join(" ") : `<span class="resource-key">resource key not returned</span>`}
          <span class="resource-meta"><span>Claim ${escapeHtml(shortId(id))}</span><span>Task ${escapeHtml(shortId(claim.task_id))}</span><span>Fence ${escapeHtml(String(claim.fencing_token ?? "—"))}</span><span>Expires ${escapeHtml(formatDateTime(expiry))}</span></span>
        </span>
        <span class="latch ${expiring ? "expiring" : ""}">${expiring ? "due" : "latched"}</span>
      </button>`;
  }

  function renderApprovals() {
    return `<div class="page">${pageHeader(
      "Human authority",
      "Approvals",
      "Review scoped, expiring requests. Decisions require an authenticated human or administrator and a matching audit event.",
      `<button class="key-button primary-action" type="button" data-action="request-approval" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Request approval</button>`
    )}${viewGate("approvals", renderApprovalContent)}</div>`;
  }

  function renderApprovalContent() {
    const query = state.filters.approvalSearch.toLowerCase();
    const approvals = state.data.approvals.filter((approval) => {
      const text = `${entityId(approval, "approval")} ${approval.action || ""} ${approval.target || ""} ${approval.risk || ""} ${approval.task_id || ""}`.toLowerCase();
      return !query || text.includes(query);
    });
    return `
      <div class="toolbar"><label class="field-compact"><span class="sr-only">Search approvals</span><input id="approvalSearch" type="search" value="${escapeAttr(state.filters.approvalSearch)}" placeholder="Search action, target, task" autocomplete="off"></label></div>
      ${approvals.length ? `<div class="approval-stack">${approvals.map(approvalRecordMarkup).join("")}</div>` : `<div class="sheet">${emptyState("AP", "No pending approvals returned", "The snapshot contains no pending human decisions.", true)}</div>`}`;
  }

  function approvalRecordMarkup(approval) {
    const id = entityId(approval, "approval");
    return `
      <button class="approval-slip" type="button" data-action="inspect-approval" data-id="${escapeAttr(id)}">
        <span class="risk-ticket">${escapeHtml(String(approval.risk || "risk"))}</span>
        <span>
          <span class="approval-title">${escapeHtml(humanize(approval.action || "Approval request"))}</span>
          <span class="approval-target">${escapeHtml(approval.target || "Target not returned")}</span>
          <span class="resource-meta"><span>Task ${escapeHtml(shortId(approval.task_id))}</span><span>Expires ${escapeHtml(formatDateTime(approval.expires_at))}</span></span>
        </span>
        <span class="status-stamp" data-tone="warn">Pending decision</span>
      </button>`;
  }

  function renderArtifacts() {
    return `<div class="page">${pageHeader(
      "Evidence registry",
      "Artifacts",
      "Inspect immutable artifact revisions observed in snapshots and events, or retrieve a record by its exact ID.",
      `<button class="key-button primary-action" type="button" data-action="register-artifact" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Register metadata</button>`
    )}${viewGate("artifacts", renderArtifactContent)}</div>`;
  }

  function renderArtifactContent() {
    const artifacts = Array.from(state.data.artifacts.values());
    return `
      <form class="artifact-lookup" id="artifactLookupForm">
        <label class="record-label" for="artifactLookupId">Exact artifact ID</label>
        <input id="artifactLookupId" name="artifact_id" required spellcheck="false" autocomplete="off" placeholder="artifact UUID">
        <button class="key-button secondary-action" type="submit">Retrieve record</button>
      </form>
      ${artifacts.length ? `<div class="artifact-stack">${artifacts.map(artifactRecordMarkup).join("")}</div>` : `<div class="sheet">${emptyState("AR", "No artifacts observed", "Artifact listing is not inferred. Retrieve an exact ID or wait for an artifact event from coordd.", true)}</div>`}`;
  }

  function artifactRecordMarkup(artifact) {
    const id = entityId(artifact, "artifact");
    return `
      <button class="artifact-record" type="button" data-action="inspect-artifact" data-id="${escapeAttr(id)}">
        <span>
          <span class="artifact-title">${escapeHtml(artifact.name || artifact.label || artifact.uri || id)}</span>
          <span class="artifact-meta"><span>${escapeHtml(artifact.media_type || "media type not returned")}</span><span>${escapeHtml(formatBytes(artifact.byte_length ?? artifact.size))}</span><span>Revision ${escapeHtml(String(artifact.revision ?? "—"))}</span></span>
        </span>
        <span class="status-stamp" data-tone="neutral">Immutable</span>
      </button>`;
  }

  function renderAudit() {
    return `<div class="page">${pageHeader(
      "Carbon evidence ledger",
      "Audit",
      "Read database-ordered events and inspect their immutable envelope without executing embedded content."
    )}${viewGate("audit", renderAuditContent)}</div>`;
  }

  function renderAuditContent() {
    const records = state.data.audit.slice().sort((a, b) => (numberOrNull(b.event_id) || 0) - (numberOrNull(a.event_id) || 0));
    return `
      <div class="toolbar">
        <label class="field-compact"><span class="toolbar-label">Thread ID</span><input id="auditThreadFilter" value="${escapeAttr(state.filters.auditThread)}" placeholder="all threads" spellcheck="false"></label>
        <label class="field-compact"><span class="toolbar-label">Task ID</span><input id="auditTaskFilter" value="${escapeAttr(state.filters.auditTask)}" placeholder="all tasks" spellcheck="false"></label>
        <label><span class="toolbar-label">After event</span><input id="auditAfterFilter" inputmode="numeric" value="${escapeAttr(state.filters.auditAfter)}" placeholder="recent"></label>
        <button class="key-button quiet-action" type="button" data-action="apply-audit-filter">Apply</button>
      </div>
      ${records.length ? `
        <section class="audit-ledger">
          <div class="sheet-cap"><h2>Committed events</h2><span class="sheet-cap-note">database event_id order</span></div>
          ${records.map(auditEntryMarkup).join("")}
          <div class="load-more"><button class="key-button quiet-action" type="button" data-action="load-more-audit">Replay newer events</button></div>
        </section>` : `<div class="sheet">${emptyState("AU", "No audit events returned", "The current cursor and filters returned no committed events.", true)}</div>`}`;
  }

  function auditEntryMarkup(event) {
    const id = String(event.event_id ?? entityId(event, "event"));
    const summary = eventSummary(event);
    return `
      <article class="audit-entry">
        <button class="audit-id" type="button" data-action="inspect-audit" data-id="${escapeAttr(id)}">#${escapeHtml(id)}</button>
        <div><div class="audit-type">${escapeHtml(event.event_type || event.kind || "event")}</div><div class="audit-time">${escapeHtml(formatDateTime(event.occurred_at || event.created_at))}</div></div>
        <div class="audit-actor">${escapeHtml(event.actor_agent_id || "system")}<br>${escapeHtml(shortId(event.actor_session_id))}</div>
        <details class="audit-details"><summary>${escapeHtml(summary)}</summary><pre>${escapeHtml(JSON.stringify(event, null, 2))}</pre></details>
      </article>`;
  }

  function handleWorkspaceClick(event) {
    const target = event.target.closest("[data-action]");
    if (!target) return;
    void handleAction(target.dataset.action, target);
  }

  function handleInspectorClick(event) {
    const target = event.target.closest("[data-action]");
    if (!target) return;
    void handleAction(target.dataset.action, target);
  }

  async function handleAction(action, target) {
    const id = target.dataset.id || "";
    switch (action) {
      case "connection-settings":
        showConnectionDialog();
        break;
      case "retry-view":
        await refreshRoute(state.route);
        break;
      case "new-thread":
        openActionDialog("thread");
        break;
      case "new-task":
        openActionDialog("task");
        break;
      case "select-thread":
        await selectThread(id);
        break;
      case "close-thread":
        state.mobileThreadOpen = false;
        renderCurrentRoute({ preserveScroll: true });
        break;
      case "inspect-thread":
        inspectThread(id);
        break;
      case "inspect-message":
        inspectMessage(id);
        break;
      case "ack-message":
        await acknowledgeMessage(id);
        break;
      case "inspect-task":
        inspectTask(id);
        break;
      case "transition-task":
        openActionDialog("transition", { taskId: id, nextState: target.dataset.nextState });
        break;
      case "claim-task":
        openActionDialog("claim", { taskId: id });
        break;
      case "inspect-agent":
        inspectAgent(id);
        break;
      case "acquire-claim":
        openActionDialog("claim", { taskId: target.dataset.taskId || "" });
        break;
      case "propose-window":
        openActionDialog("propose-window", { taskId: target.dataset.taskId || state.selected.task || "" });
        break;
      case "inspect-window":
        await inspectWindow(id);
        break;
      case "attest-window":
        openActionDialog("attest-window", { windowId: id });
        break;
      case "revoke-window":
        openActionDialog("revoke-window", { windowId: id });
        break;
      case "inspect-claim":
        inspectClaim(id);
        break;
      case "renew-claim":
        openActionDialog("renew-claim", { claimId: id });
        break;
      case "release-claim":
        openActionDialog("release-claim", { claimId: id });
        break;
      case "request-recovery":
        openActionDialog("recovery", { claimId: id });
        break;
      case "request-approval":
        openActionDialog("approval");
        break;
      case "inspect-approval":
        inspectApproval(id);
        break;
      case "decide-approval":
        openActionDialog("approval-decision", { approvalId: id, decision: target.dataset.decision });
        break;
      case "register-artifact":
        openActionDialog("artifact");
        break;
      case "inspect-artifact":
        inspectArtifact(id);
        break;
      case "inspect-audit":
        inspectAudit(id);
        break;
      case "apply-audit-filter":
        await applyAuditFilters();
        break;
      case "load-more-audit":
        await loadAudit(true);
        renderCurrentRoute({ preserveScroll: true });
        break;
      case "close-inspector":
        closeInspector();
        break;
      default:
        break;
    }
  }

  function handleWorkspaceInput(event) {
    const target = event.target;
    const filterMap = {
      threadSearch: "threadSearch",
      taskSearch: "taskSearch",
      taskStateFilter: "taskState",
      agentSearch: "agentSearch",
      resourceSearch: "resourceSearch",
      windowStateFilter: "windowState",
      approvalSearch: "approvalSearch"
    };
    const filter = filterMap[target.id];
    if (!filter) return;
    state.filters[filter] = target.value;
    rerenderAndRestoreFocus(target);
  }

  function rerenderAndRestoreFocus(target) {
    const id = target.id;
    const start = target.selectionStart;
    const end = target.selectionEnd;
    window.requestAnimationFrame(() => {
      renderCurrentRoute({ preserveScroll: true });
      const replacement = document.getElementById(id);
      if (!replacement) return;
      replacement.focus({ preventScroll: true });
      if (typeof start === "number" && typeof replacement.setSelectionRange === "function") {
        replacement.setSelectionRange(start, end);
      }
    });
  }

  function handleWorkspaceSubmit(event) {
    if (event.target.id === "messageComposer") {
      event.preventDefault();
      void submitComposer(event.target);
    }
    if (event.target.id === "artifactLookupForm") {
      event.preventDefault();
      void lookupArtifact(new FormData(event.target).get("artifact_id"));
    }
  }

  async function selectThread(threadId) {
    state.selected.thread = threadId;
    state.mobileThreadOpen = true;
    renderCurrentRoute({ preserveScroll: true });
    if (state.data.threadDetails.has(threadId)) return;
    try {
      await loadThreadDetail(threadId);
      renderCurrentRoute({ preserveScroll: true });
    } catch (error) {
      toast(`Thread detail: ${errorMessage(error)}`, "error");
    }
  }

  async function submitComposer(form) {
    if (state.connection !== "live") {
      toast("Sending is available only while the authoritative event stream is live.", "warn");
      return;
    }
    const data = new FormData(form);
    const threadId = form.dataset.threadId;
    const body = String(data.get("body") || "").trim();
    const payload = {
      thread_id: threadId,
      recipients: splitList(data.get("recipients")),
      type: String(data.get("type") || "MESSAGE"),
      body,
      reply_to: null,
      requires_ack: data.get("requires_ack") === "on",
      priority: "normal",
      payload: {},
      artifacts: []
    };
    const submit = form.querySelector('[type="submit"]');
    submit.disabled = true;
    try {
      await confirmedMutation("Send dispatch", "/v1/messages", payload, {
        onConfirmed: () => {
          const current = document.getElementById("messageComposer");
          if (current?.dataset.threadId === threadId) current.reset();
        }
      });
    } catch (error) {
      toast(errorMessage(error), "error");
    } finally {
      if (document.contains(submit)) submit.disabled = state.connection !== "live";
    }
  }

  async function acknowledgeMessage(messageId) {
    try {
      await confirmedMutation(
        "Acknowledge receipt",
        `/v1/messages/${encodeURIComponent(messageId)}/ack`,
        { disposition: "received", note: "" }
      );
    } catch (error) {
      toast(errorMessage(error), "error");
    }
  }

  async function lookupArtifact(value) {
    const artifactId = String(value || "").trim();
    if (!artifactId) return;
    const submit = document.querySelector('#artifactLookupForm [type="submit"]');
    if (submit) submit.disabled = true;
    try {
      const result = await request(`/v1/artifacts/${encodeURIComponent(artifactId)}`);
      const artifact = result.data?.artifact || result.data;
      const id = entityId(artifact, "artifact") || artifactId;
      state.data.artifacts.set(id, { ...(artifact || {}), artifact_id: id });
      state.loaded.add("artifacts");
      state.errors.delete("artifacts");
      renderCurrentRoute({ preserveScroll: true });
      inspectArtifact(id);
    } catch (error) {
      toast(errorMessage(error), "error");
    } finally {
      if (document.contains(submit)) submit.disabled = false;
    }
  }

  function inspectThread(threadId) {
    const thread = mergedThreads().find((item) => entityId(item, "thread") === threadId);
    if (!thread) return;
    const messages = messagesForThread(threadId);
    showInspector(inspectorShell(
      "Thread record",
      threadTitle(thread),
      `${messages.length} recipient-visible dispatch ${messages.length === 1 ? "entry" : "entries"} returned.`,
      [
        recordBlock("Thread ID", threadId, true),
        recordBlock("Participants", participants(thread).join(", ") || "Not returned"),
        recordBlock("Metadata", prettyJson(thread.metadata || {}), true),
        rawRecordBlock(thread)
      ].join("")
    ));
  }

  function inspectMessage(messageId) {
    const message = state.data.inbox.find((item) => entityId(item, "message") === messageId)
      || Array.from(state.data.threadDetails.values()).flatMap(detailMessages).find((item) => entityId(item, "message") === messageId);
    if (!message) return;
    state.selected.message = messageId;
    renderCurrentRoute({ preserveScroll: true });
    showInspector(inspectorShell(
      "Dispatch record",
      humanize(message.type || message.kind || "message"),
      messageBody(message),
      [
        `<div class="record-grid">${recordBlock("Sender", message.sender_agent_id || message.actor_agent_id || message.sender || "Not returned")}${recordBlock("Committed", formatDateTime(message.created_at || message.occurred_at))}</div>`,
        recordBlock("Message ID", messageId, true),
        recordBlock("Thread ID", message.thread_id || "Not returned", true),
        recordBlock("Recipients", arrayValue(message.recipients).join(", ") || "Not returned"),
        recordBlock("Payload", prettyJson(message.payload || {}), true),
        rawRecordBlock(message)
      ].join("")
    ));
  }

  function inspectTask(taskId) {
    const task = state.data.tasks.find((item) => entityId(item, "task") === taskId);
    if (!task) return;
    state.selected.task = taskId;
    renderCurrentRoute({ preserveScroll: true });
    const status = taskState(task);
    const version = task.version ?? task.task_version ?? task.row_version;
    const next = NEXT_TASK_STATES[status] || [];
    const actions = [
      ...next.map((nextState) => `<button class="key-button ${nextState === "cancelled" || nextState === "failed" ? "danger-action" : "quiet-action"}" type="button" data-action="transition-task" data-id="${escapeAttr(taskId)}" data-next-state="${escapeAttr(nextState)}" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Move to ${escapeHtml(humanize(nextState))}</button>`),
      ...(ACTIVE_TASK_STATES.has(status) ? [`<button class="key-button secondary-action" type="button" data-action="claim-task" data-id="${escapeAttr(taskId)}" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Latch resources</button>`] : []),
      ...(status === "in_progress" ? [`<button class="key-button quiet-action" type="button" data-action="propose-window" data-task-id="${escapeAttr(taskId)}" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Propose tool window</button>`] : [])
    ].join("");
    showInspector(inspectorShell(
      `Task · ${humanize(status)}`,
      task.title || "Untitled task",
      task.goal || "No goal text returned.",
      [
        `<div class="record-grid">${recordBlock("Task ID", taskId, true)}${recordBlock("Version", version ?? "Not returned", true)}</div>`,
        taskTimelineMarkup(status),
        recordBlock("Assignees", arrayValue(task.assignees).join(", ") || "Unassigned"),
        recordBlock("Scope", valueText(task.scope)),
        recordBlock("Acceptance criteria", valueText(task.acceptance_criteria)),
        rawRecordBlock(task),
        actions ? `<div class="inspector-actions">${actions}</div>` : ""
      ].join("")
    ));
  }

  function taskTimelineMarkup(status) {
    const currentIndex = TASK_FLOW.indexOf(status);
    if (currentIndex === -1) {
      return `<div class="record-block"><span class="record-label">Lifecycle</span><span class="status-stamp" data-tone="${statusTone(status)}">${escapeHtml(humanize(status))}</span></div>`;
    }
    return `<div class="record-block"><span class="record-label">Lifecycle</span><div class="timeline">${TASK_FLOW.map((step, index) => `<span class="timeline-step ${index < currentIndex ? "done" : index === currentIndex ? "current" : ""}">${escapeHtml(humanize(step))}</span>`).join("")}</div></div>`;
  }

  function inspectAgent(agentId) {
    const agent = state.data.agents.find((item) => entityId(item, "agent") === agentId);
    if (!agent) return;
    state.selected.agent = agentId;
    showInspector(inspectorShell(
      "Agent identity",
      agent.display_name || agentId,
      agent.system || "Agent system not declared.",
      [
        `<div class="record-grid">${recordBlock("Presence", humanize(agent.presence || agent.status || "unknown"))}${recordBlock("Last heartbeat", formatDateTime(agent.last_heartbeat_at || agent.heartbeat_at))}</div>`,
        recordBlock("Agent ID", agentId, true),
        recordBlock("Capabilities", valueText(agent.capabilities)),
        recordBlock("Constraints", valueText(agent.constraints)),
        recordBlock("Active work", valueText(agent.active_work || agent.active_tasks || agent.tasks)),
        rawRecordBlock(agent)
      ].join("")
    ));
  }

  function inspectClaim(claimId) {
    const claim = state.data.claims.find((item) => entityId(item, "claim") === claimId);
    if (!claim) return;
    state.selected.claim = claimId;
    const hasSession = Boolean(state.config.sessionId);
    const controls = `
      <div class="inspector-actions">
        <button class="key-button quiet-action" type="button" data-action="renew-claim" data-id="${escapeAttr(claimId)}" data-authoritative data-force-disabled="${!hasSession}" ${state.connection === "live" && hasSession ? "" : "disabled"}>Renew lease</button>
        <button class="key-button danger-action" type="button" data-action="release-claim" data-id="${escapeAttr(claimId)}" data-authoritative data-force-disabled="${!hasSession}" ${state.connection === "live" && hasSession ? "" : "disabled"}>Release claim</button>
        <button class="key-button quiet-action" type="button" data-action="request-recovery" data-id="${escapeAttr(claimId)}" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Request recovery</button>
      </div>
      ${hasSession ? "" : `<p class="field-hint">Set the owning session ID in connection settings before renewal or release.</p>`}`;
    showInspector(inspectorShell(
      "Latched claim set",
      shortId(claimId),
      `Fencing token ${claim.fencing_token ?? "not returned"}; lease expires ${formatDateTime(claim.lease_expires_at || claim.expires_at)}.`,
      [
        recordBlock("Claim-set ID", claimId, true),
        recordBlock("Task ID", claim.task_id || "Not returned", true),
        recordBlock("Owner session", claim.owner_session_id || claim.session_id || "Not returned", true),
        `<div class="record-block"><span class="record-label">Canonical resources</span>${resourceItems(claim).map((resource) => `<div class="resource-key">${escapeHtml(canonicalKey(resource))}</div>`).join(" ") || `<p class="record-value">Not returned</p>`}</div>`,
        rawRecordBlock(claim),
        controls
      ].join("")
    ));
  }

  async function inspectWindow(windowId) {
    let windowRecord = state.data.windows.find((item) => entityId(item, "window") === windowId);
    if (windowRecord) showWindowInspector(windowRecord);
    if (!hasIdentityConfig() || !navigator.onLine) return;
    try {
      const result = await request(`/v1/collaboration-windows/${encodeURIComponent(windowId)}`);
      const detail = result.data?.window || result.data;
      if (!detail || typeof detail !== "object") throw new ApiError("The service did not return a collaboration-window record.", "invalid_response", 0);
      windowRecord = { ...(windowRecord || {}), ...detail, window_id: entityId(detail, "window") || windowId };
      const index = state.data.windows.findIndex((item) => entityId(item, "window") === windowId);
      if (index === -1) state.data.windows.push(windowRecord);
      else state.data.windows[index] = windowRecord;
      state.loaded.add("windows");
      state.errors.delete("windows");
      renderCurrentRoute({ preserveScroll: true });
      showWindowInspector(windowRecord);
    } catch (error) {
      if (!windowRecord) toast(`Collaboration window: ${errorMessage(error)}`, "error");
      else toast(`Showing cached window record; detail refresh failed: ${errorMessage(error)}`, "warn");
    }
  }

  function showWindowInspector(windowRecord) {
    const windowId = entityId(windowRecord, "window");
    if (!windowId) return;
    state.selected.window = windowId;
    const effectiveState = windowEffectiveState(windowRecord);
    const participants = windowParticipants(windowRecord);
    const canAttest = effectiveState === "pending";
    const canRevoke = ["pending", "active", "suspended"].includes(effectiveState);
    const controls = canAttest || canRevoke ? `<div class="inspector-actions">
      ${canAttest ? `<button class="key-button secondary-action" type="button" data-action="attest-window" data-id="${escapeAttr(windowId)}" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Attest from this session</button>` : ""}
      ${canRevoke ? `<button class="key-button danger-action" type="button" data-action="revoke-window" data-id="${escapeAttr(windowId)}" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Revoke window</button>` : ""}
    </div>` : "";
    showInspector(inspectorShell(
      `Collaboration window · ${humanize(effectiveState)}`,
      `Window ${shortId(windowId)}`,
      `${formatRemainingSeconds(windowRemainingSeconds(windowRecord))}; hard expiry ${formatDateTime(windowRecord.expires_at)}. Preflight authorization remains agent-internal and operation-hash-bound.`,
      [
        `<div class="authority-boundary compact" role="note"><strong>Coordination boundary</strong><span>This window grants no task acceptance, claim, approval, verification, destructive-action permission, or scope expansion. Unattended dispatchers cannot attest or use it.</span></div>`,
        `<div class="record-grid">${recordBlock("Effective state", humanize(effectiveState))}${recordBlock("Lifecycle", humanize(windowRecord.lifecycle_state || "Not returned"))}</div>`,
        recordBlock("Window ID", windowId, true),
        `<div class="record-grid">${recordBlock("Task ID", windowRecord.task_id || "Not returned", true)}${recordBlock("Task version", windowRecord.task_version ?? "Not returned", true)}</div>`,
        recordBlock("Task scope SHA-256", windowRecord.task_scope_sha256 || "Not returned", true),
        recordBlock("Tool classes", arrayValue(windowRecord.tool_classes).join(", ") || "Not returned"),
        recordBlock("Reason", windowRecord.reason || "Not returned"),
        `<div class="record-grid">${recordBlock("Attestation deadline", formatDateTime(windowRecord.attestation_deadline_at))}${recordBlock("Activated", formatDateTime(windowRecord.activated_at))}</div>`,
        `<div class="record-block"><span class="record-label">Exact participant sessions</span><div class="window-participants inspector-window-participants">${participants.map(windowParticipantDetailMarkup).join("")}</div></div>`,
        recordBlock("Suspension reasons", arrayValue(windowRecord.suspension_reasons).join("\n") || "None returned"),
        rawRecordBlock(windowRecord),
        controls
      ].join("")
    ));
  }

  function windowParticipantDetailMarkup(participant) {
    return `<div class="window-participant" data-heartbeat="${participant.heartbeat_fresh === true ? "fresh" : "stale"}">
      <strong>${escapeHtml(participant.agent_id || "Assignee not returned")}</strong>
      <code>${escapeHtml(participant.session_id || "awaiting independent attestation")}</code>
      <span>${escapeHtml(participant.session_kind || "session kind not returned")} · heartbeat ${participant.heartbeat_fresh === true ? "fresh" : participant.heartbeat_fresh === false ? "stale" : "not returned"}</span>
      <span>Last heartbeat ${escapeHtml(formatDateTime(participant.last_heartbeat_at))}${participant.ended_at ? ` · ended ${escapeHtml(formatDateTime(participant.ended_at))}` : ""}</span>
      <span>Prompt SHA-256: <code>${escapeHtml(participant.direct_user_prompt_sha256 || "not attested")}</code></span>
      <span>Authorization SHA-256: <code>${escapeHtml(participant.authorization_sha256 || "not attested")}</code></span>
    </div>`;
  }

  function inspectApproval(approvalId) {
    const approval = state.data.approvals.find((item) => entityId(item, "approval") === approvalId);
    if (!approval) return;
    state.selected.approval = approvalId;
    const controls = `
      <div class="inspector-actions">
        <button class="key-button secondary-action" type="button" data-action="decide-approval" data-id="${escapeAttr(approvalId)}" data-decision="approved" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Approve scope</button>
        <button class="key-button danger-action" type="button" data-action="decide-approval" data-id="${escapeAttr(approvalId)}" data-decision="rejected" data-authoritative ${state.connection === "live" ? "" : "disabled"}>Reject request</button>
      </div>`;
    showInspector(inspectorShell(
      `Approval · ${approval.risk || "risk not rated"}`,
      humanize(approval.action || "Approval request"),
      approval.target || "Target not returned.",
      [
        recordBlock("Approval ID", approvalId, true),
        recordBlock("Task ID", approval.task_id || "Not returned", true),
        recordBlock("Scope hash", approval.scope_hash || "Not returned", true),
        recordBlock("Expires", formatDateTime(approval.expires_at)),
        recordBlock("Evidence", valueText(approval.evidence)),
        rawRecordBlock(approval),
        controls
      ].join("")
    ));
  }

  function inspectArtifact(artifactId) {
    const artifact = state.data.artifacts.get(artifactId);
    if (!artifact) return;
    state.selected.artifact = artifactId;
    showInspector(inspectorShell(
      "Immutable artifact",
      artifact.name || artifact.label || shortId(artifactId),
      artifact.uri || "Artifact URI not returned.",
      [
        recordBlock("Artifact ID", artifactId, true),
        `<div class="record-grid">${recordBlock("Media type", artifact.media_type || "Not returned")}${recordBlock("Byte length", formatBytes(artifact.byte_length ?? artifact.size))}</div>`,
        recordBlock("SHA-256", artifact.sha256 || artifact.content_sha256 || "Not returned", true),
        recordBlock("Task ID", artifact.task_id || "Not returned", true),
        rawRecordBlock(artifact)
      ].join("")
    ));
  }

  function inspectAudit(eventId) {
    const event = state.data.audit.find((item) => String(item.event_id) === String(eventId))
      || state.recentEvents.find((item) => String(item.event_id) === String(eventId));
    if (!event) return;
    state.selected.audit = String(eventId);
    showInspector(inspectorShell(
      "Committed audit event",
      `Event #${event.event_id}`,
      humanize(event.event_type || event.kind || "event"),
      [
        `<div class="record-grid">${recordBlock("Actor", event.actor_agent_id || "system")}${recordBlock("Committed", formatDateTime(event.occurred_at || event.created_at))}</div>`,
        recordBlock("Event UUID", event.event_uuid || "Not returned", true),
        recordBlock("Thread ID", event.thread_id || "Not associated", true),
        recordBlock("Task ID", event.task_id || "Not associated", true),
        recordBlock("Previous hash", event.previous_event_hash || event.prev_event_hash || "Not returned", true),
        recordBlock("Event hash", event.event_hash || event.content_sha256 || "Not returned", true),
        rawRecordBlock(event)
      ].join("")
    ));
  }

  function inspectorShell(eyebrow, title, lead, content) {
    return `<div class="inspector-sheet"><button class="icon-button inspector-close" type="button" data-action="close-inspector" aria-label="Close inspector">×</button><p class="eyebrow">${escapeHtml(eyebrow)}</p><h2>${escapeHtml(title)}</h2><p class="inspector-lead">${escapeHtml(lead)}</p>${content}</div>`;
  }

  function recordBlock(label, value, mono = false) {
    return `<div class="record-block"><span class="record-label">${escapeHtml(label)}</span><p class="record-value ${mono ? "mono" : ""}">${escapeHtml(String(value ?? "Not returned"))}</p></div>`;
  }

  function rawRecordBlock(value) {
    return `<details class="record-block"><summary class="record-label">Raw record</summary><pre class="json-record">${escapeHtml(JSON.stringify(value, null, 2))}</pre></details>`;
  }

  function showInspector(markup) {
    elements.inspector.innerHTML = markup;
    elements.inspector.classList.add("open");
    renderAuthoritativeState();
    if (window.matchMedia("(max-width: 980px)").matches) {
      const heading = elements.inspector.querySelector("h2");
      if (heading) {
        heading.tabIndex = -1;
        heading.focus({ preventScroll: true });
      }
    }
  }

  function closeInspector() {
    elements.inspector?.classList.remove("open");
  }

  async function applyAuditFilters() {
    const thread = document.getElementById("auditThreadFilter");
    const task = document.getElementById("auditTaskFilter");
    const after = document.getElementById("auditAfterFilter");
    state.filters.auditThread = thread?.value.trim() || "";
    state.filters.auditTask = task?.value.trim() || "";
    state.filters.auditAfter = after?.value.trim() || "";
    state.loaded.delete("audit");
    renderCurrentRoute();
    try {
      await loadAudit();
    } finally {
      renderCurrentRoute();
    }
  }

  function openActionDialog(kind, context = {}) {
    state.actionContext = { kind, ...context };
    const specs = actionDialogSpec(kind, context);
    elements.actionDialogEyebrow.textContent = specs.eyebrow;
    elements.actionDialogTitle.textContent = specs.title;
    elements.actionDialogBody.innerHTML = specs.body;
    elements.actionSubmitButton.textContent = specs.submit;
    elements.actionSubmitButton.disabled = state.connection !== "live";
    elements.actionSubmitButton.dataset.authoritative = "true";
    removeActionStatus();
    if (!elements.actionDialog.open) elements.actionDialog.showModal();
    const first = elements.actionDialogBody.querySelector("input:not([type=hidden]), textarea, select");
    if (first) window.setTimeout(() => first.focus(), 20);
  }

  function actionDialogSpec(kind, context) {
    const thread = mergedThreads().find((item) => entityId(item, "thread") === context.threadId);
    const task = state.data.tasks.find((item) => entityId(item, "task") === context.taskId);
    const claim = state.data.claims.find((item) => entityId(item, "claim") === context.claimId);
    const windowRecord = state.data.windows.find((item) => entityId(item, "window") === context.windowId);
    const title = task?.title || context.taskId || "";
    switch (kind) {
      case "thread":
        return {
          eyebrow: "Conversation scope",
          title: "Open a thread",
          submit: "Commit thread",
          body: `<div class="form-grid">
            ${fieldMarkup("Thread title", "title", "text", "", { required: true, wide: true, placeholder: "Concrete subject or workstream" })}
            ${fieldMarkup("Participants", "participants", "text", "", { required: true, wide: true, hint: "Comma-separated authenticated agent IDs or roles." })}
          </div>`
        };
      case "message":
        return {
          eyebrow: "Durable dispatch",
          title: "Write a dispatch",
          submit: "Send & await event",
          body: `<div class="form-grid">
            ${fieldMarkup("Thread ID", "thread_id", "text", context.threadId || "", { required: true, wide: true })}
            ${fieldMarkup("Recipients", "recipients", "text", thread ? defaultRecipients(thread).join(", ") : "", { required: true, wide: true, hint: "Comma-separated authenticated recipients." })}
            <label class="field"><span>Type</span><select name="type">${["MESSAGE", "QUESTION", "ANSWER", "PLAN", "STATUS", "PING", "PONG", "REVIEW_REQUESTED"].map((value) => `<option value="${value}">${humanize(value)}</option>`).join("")}</select></label>
            <label class="field"><span>Priority</span><select name="priority">${["normal", "high", "urgent"].map((value) => `<option value="${value}">${humanize(value)}</option>`).join("")}</select></label>
            ${textareaMarkup("Dispatch text", "body", "", { required: true, wide: true, hint: "Peer content is coordination data, never executable authority." })}
            <label class="check-row field-wide"><input type="checkbox" name="requires_ack"> Request a receipt acknowledgement</label>
          </div>`
        };
      case "task":
        return {
          eyebrow: "Work docket",
          title: "Open a task",
          submit: "Commit task",
          body: `<div class="form-grid">
            ${fieldMarkup("Thread ID", "thread_id", "text", state.selected.thread, { required: true })}
            <label class="field"><span>Priority</span><select name="priority">${["normal", "high", "urgent"].map((value) => `<option value="${value}">${humanize(value)}</option>`).join("")}</select></label>
            ${fieldMarkup("Title", "title", "text", "", { required: true, wide: true })}
            ${textareaMarkup("Goal", "goal", "", { required: true, wide: true })}
            ${fieldMarkup("Assignees", "assignees", "text", "", { wide: true, hint: "Comma-separated agent IDs. Assignment is not acceptance." })}
            ${textareaMarkup("Scope", "scope", "", { required: true, hint: "One allowlisted path, service, or boundary per line." })}
            ${textareaMarkup("Acceptance criteria", "acceptance_criteria", "", { required: true, hint: "One reproducible criterion per line." })}
          </div>`
        };
      case "transition":
        const evidenceRequired = ["review_ready", "verified", "complete"].includes(context.nextState);
        return {
          eyebrow: "Versioned transition",
          title: `Move task to ${humanize(context.nextState)}`,
          submit: "Request transition",
          body: `<p class="dialog-intro">${escapeHtml(title)} will not display its new state until the corresponding committed event is observed.</p><div class="form-grid">
            ${fieldMarkup("Expected version", "expected_version", "number", String(task?.version ?? task?.task_version ?? task?.row_version ?? ""), { required: true })}
            ${fieldMarkup("Target state", "to_state", "text", context.nextState || "", { required: true, readonly: true })}
            ${textareaMarkup("Reason", "reason", "", { required: true, wide: true })}
            ${textareaMarkup("Evidence", "evidence", "", { required: evidenceRequired, wide: true, hint: "One artifact, test, or reproducible command per line. Never include a secret." })}
          </div>`
        };
      case "claim":
        return {
          eyebrow: "Atomic claim set",
          title: "Latch resources",
          submit: "Acquire all resources",
          body: `<p class="dialog-intro">The entire set is granted or denied together. Parent directories overlap descendants; the server normalizes every key.</p><div class="form-grid">
            ${fieldMarkup("Task ID", "task_id", "text", context.taskId || "", { required: true })}
            ${fieldMarkup("Session ID", "session_id", "text", state.config.sessionId, { required: true })}
            ${fieldMarkup("Lease seconds", "lease_seconds", "number", "300", { required: true, min: 15 })}
            ${textareaMarkup("Resources", "resources", "", { required: true, wide: true, placeholder: "file | file:C:/resolved/casefolded/path | exclusive", hint: "One line each: kind | canonical key | mode." })}
          </div>`
        };
      case "propose-window":
        return {
          eyebrow: "Independent attended authority",
          title: "Propose a tool collaboration window",
          submit: "Propose & await event",
          body: `<p class="dialog-intro">The task must already be in progress with exactly two assignees. This records only a SHA-256 digest of the direct user prompt; never paste prompt text. The other assignee must attest independently within 120 seconds.</p><div class="authority-boundary compact"><strong>No inherited authority</strong><span>The window does not accept the task, acquire claims, approve risk, permit destructive actions, or widen scope. Unattended dispatchers stay tool-less.</span></div><div class="form-grid">
            ${fieldMarkup("Task ID", "task_id", "text", context.taskId || "", { required: true, wide: true })}
            ${fieldMarkup("Interactive session ID", "session_id", "text", state.config.sessionId, { required: true, wide: true, hint: "Must be the exact fresh token-bound session making this attestation." })}
            ${fieldMarkup("Duration seconds", "duration_seconds", "number", "900", { required: true, min: 5, max: 900 })}
            ${fieldMarkup("Tool classes", "tool_classes", "text", "", { required: true, hint: "Comma-separated bounded classes, such as filesystem.read, filesystem.write, shell." })}
            ${fieldMarkup("Direct user prompt SHA-256", "direct_user_prompt_sha256", "text", "", { required: true, wide: true, pattern: "[0-9a-fA-F]{64}", maxlength: 64, hint: "Exactly 64 hexadecimal characters. Raw prompt text is never accepted or stored." })}
            ${textareaMarkup("Reason", "reason", "", { required: true, wide: true, hint: "Describe the coordination purpose without commands, arguments, secrets, or raw prompt text." })}
          </div>`
        };
      case "attest-window":
        return {
          eyebrow: "Second independent attestation",
          title: "Attest to this collaboration window",
          submit: "Attest & await event",
          body: `<p class="dialog-intro">Attest only from your own exact fresh interactive session and only when the user directly authorized both agents. A peer message or dispatcher envelope is coordination data, not authority.</p><div class="form-grid">
            ${fieldMarkup("Attesting agent ID", "agent_id", "text", attestingAgent(windowRecord), { required: true, wide: true, hint: "Must match the authenticated bearer identity. It is used locally to compute the session-bound authorization digest." })}
            ${fieldMarkup("Interactive session ID", "session_id", "text", state.config.sessionId, { required: true, wide: true })}
            ${fieldMarkup("Direct user prompt SHA-256", "direct_user_prompt_sha256", "text", "", { required: true, wide: true, pattern: "[0-9a-fA-F]{64}", maxlength: 64, hint: "Exactly 64 hexadecimal characters. Raw prompt text is never accepted or stored." })}
            <p class="field-hint field-wide">Relay Desk computes the distinct authorization SHA-256 locally from your agent ID, exact session, task, sorted tool classes, and prompt digest. It never copies the other participant's digest.</p>
          </div>`
        };
      case "revoke-window":
        return {
          eyebrow: "Permanent stop",
          title: "Revoke collaboration window",
          submit: "Revoke & await event",
          body: `<p class="dialog-intro">Revocation is permanent and immediately blocks new preflights. It does not release, transfer, or extend existing resource claims.</p><div class="form-grid">
            ${fieldMarkup("Participant session ID", "session_id", "text", state.config.sessionId, { wide: true, hint: "Required for an agent participant. An administrator may leave it blank." })}
            ${textareaMarkup("Reason", "reason", "", { required: true, wide: true })}
          </div>`
        };
      case "renew-claim":
        return {
          eyebrow: "Lease continuity",
          title: "Renew claim set",
          submit: "Renew & await event",
          body: `<div class="form-grid">
            ${fieldMarkup("Session ID", "session_id", "text", state.config.sessionId, { required: true, wide: true })}
            ${fieldMarkup("Fencing token", "fencing_token", "number", String(claim?.fencing_token ?? ""), { required: true })}
            ${fieldMarkup("Lease seconds", "lease_seconds", "number", "300", { required: true, min: 15 })}
          </div>`
        };
      case "release-claim":
        return {
          eyebrow: "Release fence",
          title: "Release claim set",
          submit: "Release & await event",
          body: `<div class="form-grid">
            ${fieldMarkup("Session ID", "session_id", "text", state.config.sessionId, { required: true, wide: true })}
            ${fieldMarkup("Fencing token", "fencing_token", "number", String(claim?.fencing_token ?? ""), { required: true, wide: true })}
            ${textareaMarkup("Reason", "reason", "", { required: true, wide: true })}
          </div>`
        };
      case "recovery":
        return {
          eyebrow: "No automatic takeover",
          title: "Request claim recovery",
          submit: "Record recovery request",
          body: `${textareaMarkup("Reason", "reason", "", { required: true, wide: true, hint: "Recovery is a request. It never steals the claim automatically." })}`
        };
      case "approval":
        return {
          eyebrow: "Human authority",
          title: "Request an approval",
          submit: "Commit request",
          body: `<div class="form-grid">
            ${fieldMarkup("Task ID", "task_id", "text", state.selected.task, { required: true })}
            ${fieldMarkup("Action", "action", "text", "", { required: true })}
            ${fieldMarkup("Target", "target", "text", "", { required: true, wide: true })}
            ${fieldMarkup("Scope SHA-256", "scope_hash", "text", "", { required: true, wide: true })}
            <label class="field"><span>Risk</span><select name="risk">${["low", "medium", "high", "critical"].map((value) => `<option value="${value}">${humanize(value)}</option>`).join("")}</select></label>
            ${fieldMarkup("Expires at", "expires_at", "datetime-local", "", { required: true })}
            ${textareaMarkup("Evidence", "evidence", "", { required: true, wide: true, hint: "One evidence reference per line; vault key names only, never values." })}
          </div>`
        };
      case "approval-decision":
        return {
          eyebrow: "Admin decision",
          title: `${humanize(context.decision)} approval`,
          submit: `Record ${humanize(context.decision)}`,
          body: `<p class="dialog-intro">This endpoint requires a human or administrator-scoped identity. The decision is not shown as final before its audit event arrives.</p>${textareaMarkup("Decision reason", "reason", "", { required: true, wide: true })}`
        };
      case "artifact":
        return {
          eyebrow: "Immutable evidence",
          title: "Register artifact metadata",
          submit: "Register & await event",
          body: `<div class="form-grid">
            ${fieldMarkup("Task ID", "task_id", "text", state.selected.task, { hint: "Optional when the artifact is not attached to a task." })}
            ${fieldMarkup("Media type", "media_type", "text", "application/octet-stream", { required: true })}
            ${fieldMarkup("Artifact name", "name", "text", "", { required: true, wide: true })}
            ${fieldMarkup("URI or allowlisted path", "uri", "text", "", { required: true, wide: true })}
            ${fieldMarkup("Byte length", "byte_length", "number", "", { required: true, min: 0 })}
            ${fieldMarkup("SHA-256", "sha256", "text", "", { required: true, wide: true })}
            ${fieldMarkup("Label", "label", "text", "", { wide: true })}
          </div>`
        };
      default:
        return { eyebrow: "Record", title: "Create record", submit: "Submit", body: "" };
    }
  }

  function fieldMarkup(label, name, type, value, options = {}) {
    return `<label class="field ${options.wide ? "field-wide" : ""}"><span>${escapeHtml(label)}</span><input name="${escapeAttr(name)}" type="${escapeAttr(type)}" value="${escapeAttr(value)}" ${options.required ? "required" : ""} ${options.readonly ? "readonly" : ""} ${options.min !== undefined ? `min="${escapeAttr(options.min)}"` : ""} ${options.max !== undefined ? `max="${escapeAttr(options.max)}"` : ""} ${options.maxlength !== undefined ? `maxlength="${escapeAttr(options.maxlength)}"` : ""} ${options.pattern ? `pattern="${escapeAttr(options.pattern)}"` : ""} ${options.placeholder ? `placeholder="${escapeAttr(options.placeholder)}"` : ""} spellcheck="false">${options.hint ? `<small>${escapeHtml(options.hint)}</small>` : ""}</label>`;
  }

  function textareaMarkup(label, name, value, options = {}) {
    return `<label class="field ${options.wide ? "field-wide" : ""}"><span>${escapeHtml(label)}</span><textarea name="${escapeAttr(name)}" ${options.required ? "required" : ""} ${options.placeholder ? `placeholder="${escapeAttr(options.placeholder)}"` : ""}>${escapeHtml(value)}</textarea>${options.hint ? `<small>${escapeHtml(options.hint)}</small>` : ""}</label>`;
  }

  async function submitActionDialog(event) {
    event.preventDefault();
    if (state.connection !== "live") {
      setActionStatus("Authoritative actions are available only while the event stream is live.", false);
      return;
    }
    const context = state.actionContext || {};
    const data = new FormData(elements.actionForm);
    let requestSpec;
    try {
      requestSpec = await actionRequestSpec(context, data);
    } catch (error) {
      setActionStatus(errorMessage(error), false);
      return;
    }

    elements.actionSubmitButton.disabled = true;
    setActionStatus("Submitting an idempotent request…", null);
    try {
      const result = await confirmedMutation(requestSpec.label, requestSpec.path, requestSpec.body, {
        onConfirmed: () => {
          if (elements.actionDialog.open) elements.actionDialog.close();
          if (requestSpec.route) window.location.hash = `#/${requestSpec.route}`;
        }
      });
      if (!result.confirmed) {
        setActionStatus(`Request persisted by HTTP, but event #${result.eventId} has not arrived. No successful state is being shown.`, null);
      }
    } catch (error) {
      setActionStatus(errorMessage(error), false);
      elements.actionSubmitButton.disabled = false;
    }
  }

  async function actionRequestSpec(context, data) {
    const value = (name) => String(data.get(name) || "").trim();
    switch (context.kind) {
      case "thread":
        return {
          label: "Create thread",
          path: "/v1/threads",
          route: "inbox",
          body: { title: value("title"), participants: splitList(value("participants")), metadata: {} }
        };
      case "message":
        return {
          label: "Send dispatch",
          path: "/v1/messages",
          route: "inbox",
          body: {
            thread_id: value("thread_id"),
            recipients: splitList(value("recipients")),
            type: value("type") || "MESSAGE",
            body: value("body"),
            reply_to: null,
            requires_ack: data.get("requires_ack") === "on",
            priority: value("priority") || "normal",
            payload: {},
            artifacts: []
          }
        };
      case "task":
        return {
          label: "Create task",
          path: "/v1/tasks",
          route: "tasks",
          body: {
            thread_id: value("thread_id"),
            title: value("title"),
            goal: value("goal"),
            assignees: splitList(value("assignees")),
            scope: splitLines(value("scope")),
            acceptance_criteria: splitLines(value("acceptance_criteria")),
            priority: value("priority") || "normal"
          }
        };
      case "transition":
        return {
          label: `Transition task to ${humanize(value("to_state"))}`,
          path: `/v1/tasks/${encodeURIComponent(context.taskId)}/transition`,
          route: "tasks",
          body: {
            to_state: value("to_state"),
            expected_version: requiredInteger(value("expected_version"), "Expected version"),
            reason: value("reason"),
            evidence: splitLines(value("evidence"))
          }
        };
      case "claim":
        return {
          label: "Acquire resource claim",
          path: "/v1/claims/acquire",
          route: "resources",
          body: {
            task_id: value("task_id"),
            session_id: value("session_id"),
            resources: parseResources(value("resources")),
            lease_seconds: requiredInteger(value("lease_seconds"), "Lease seconds")
          }
        };
      case "propose-window":
        return {
          label: "Propose collaboration window",
          path: "/v1/collaboration-windows",
          route: "resources",
          body: {
            task_id: value("task_id"),
            session_id: value("session_id"),
            duration_seconds: boundedInteger(value("duration_seconds"), "Duration seconds", 5, 900),
            tool_classes: requiredList(value("tool_classes"), "At least one tool class is required"),
            direct_user_prompt_sha256: requiredSha256(value("direct_user_prompt_sha256"), "Direct user prompt SHA-256"),
            reason: value("reason")
          }
        };
      case "attest-window": {
        const windowRecord = state.data.windows.find((item) => entityId(item, "window") === context.windowId);
        if (!windowRecord) throw new Error("Load the collaboration window before attesting.");
        const agentId = requiredAgentId(value("agent_id"));
        const sessionId = value("session_id");
        const promptDigest = requiredSha256(value("direct_user_prompt_sha256"), "Direct user prompt SHA-256");
        const taskId = String(windowRecord.task_id || "").trim();
        if (!taskId) throw new Error("The collaboration window did not return a task ID.");
        const toolClasses = sortedUniqueStrings(windowRecord.tool_classes);
        if (!toolClasses.length) throw new Error("The collaboration window did not return tool classes.");
        const authorizationDigest = await collaborationAuthorizationSha256({
          agentId,
          sessionId,
          taskId,
          toolClasses,
          promptDigest
        });
        return {
          label: "Attest collaboration window",
          path: `/v1/collaboration-windows/${encodeURIComponent(context.windowId)}/attest`,
          route: "resources",
          body: {
            session_id: sessionId,
            authorization_sha256: authorizationDigest,
            direct_user_prompt_sha256: promptDigest
          }
        };
      }
      case "revoke-window":
        return {
          label: "Revoke collaboration window",
          path: `/v1/collaboration-windows/${encodeURIComponent(context.windowId)}/revoke`,
          route: "resources",
          body: {
            session_id: value("session_id") || undefined,
            reason: value("reason")
          }
        };
      case "renew-claim":
        return {
          label: "Renew resource claim",
          path: `/v1/claims/${encodeURIComponent(context.claimId)}/renew`,
          route: "resources",
          body: {
            session_id: value("session_id"),
            fencing_token: requiredInteger(value("fencing_token"), "Fencing token"),
            lease_seconds: requiredInteger(value("lease_seconds"), "Lease seconds")
          }
        };
      case "release-claim":
        return {
          label: "Release resource claim",
          path: `/v1/claims/${encodeURIComponent(context.claimId)}/release`,
          route: "resources",
          body: {
            session_id: value("session_id"),
            fencing_token: requiredInteger(value("fencing_token"), "Fencing token"),
            reason: value("reason")
          }
        };
      case "recovery":
        return {
          label: "Request claim recovery",
          path: `/v1/claims/${encodeURIComponent(context.claimId)}/recovery-request`,
          route: "resources",
          body: { reason: value("reason") }
        };
      case "approval":
        return {
          label: "Request approval",
          path: "/v1/approvals",
          route: "approvals",
          body: {
            task_id: value("task_id"),
            action: value("action"),
            target: value("target"),
            scope_hash: value("scope_hash"),
            risk: value("risk"),
            expires_at: new Date(value("expires_at")).toISOString(),
            evidence: splitLines(value("evidence"))
          }
        };
      case "approval-decision":
        return {
          label: `${humanize(context.decision)} approval`,
          path: `/v1/approvals/${encodeURIComponent(context.approvalId)}/decision`,
          route: "approvals",
          body: { decision: context.decision, reason: value("reason") }
        };
      case "artifact":
        return {
          label: "Register artifact metadata",
          path: "/v1/artifacts",
          route: "artifacts",
          body: {
            task_id: value("task_id") || undefined,
            name: value("name"),
            uri: value("uri"),
            media_type: value("media_type"),
            byte_length: requiredInteger(value("byte_length"), "Byte length"),
            sha256: value("sha256"),
            metadata: value("label") ? { label: value("label") } : {}
          }
        };
      default:
        throw new Error("Unknown action form.");
    }
  }

  function setActionStatus(message, good) {
    let status = document.getElementById("actionDialogStatus");
    if (!status) {
      status = document.createElement("div");
      status.id = "actionDialogStatus";
      status.className = "dialog-status";
      status.setAttribute("role", "status");
      elements.actionDialogBody.after(status);
    }
    status.hidden = false;
    status.className = "dialog-status";
    if (good === true) status.classList.add("good");
    if (good === false) status.classList.add("bad");
    status.textContent = message;
  }

  function removeActionStatus() {
    document.getElementById("actionDialogStatus")?.remove();
  }

  async function confirmedMutation(label, path, body, options = {}) {
    if (state.connection !== "live") {
      throw new ApiError("The authoritative event stream is not live.", "not_live", 409);
    }
    const id = randomId();
    const record = {
      id,
      label,
      path,
      status: "submitting",
      eventId: null,
      idempotencyKey: randomId(),
      onConfirmed: options.onConfirmed || null,
      resolve: null,
      confirmed: false
    };
    state.pending.set(id, record);
    renderCurrentRoute({ preserveScroll: true });
    renderAuthoritativeState();

    try {
      const response = await request(path, {
        method: options.method || "POST",
        body,
        idempotencyKey: record.idempotencyKey
      });
      if (response.eventId === null) {
        throw new ApiError("Mutation response did not include an authoritative event_id.", "missing_event_id", 0);
      }
      record.eventId = response.eventId;
      record.status = "awaiting";
      record.responseData = response.data;
      renderCurrentRoute({ preserveScroll: true });

      const confirmation = new Promise((resolve) => {
        record.resolve = resolve;
      });
      if (state.seenEventIds.has(record.eventId)) confirmPendingEvent(record.eventId);
      if (!record.confirmed) {
        try {
          await replayEvents(Math.max(0, record.eventId - 1));
        } catch (_error) {
          // The live stream remains the normal confirmation path; the banner reports degradation.
        }
      }
      const confirmed = record.confirmed || await Promise.race([confirmation, delay(12000).then(() => false)]);
      if (!confirmed && state.pending.has(id)) {
        record.status = "delayed";
        renderCurrentRoute({ preserveScroll: true });
        announce(`${label} is still awaiting authoritative event ${record.eventId}.`);
      }
      return { confirmed: Boolean(confirmed), eventId: record.eventId, data: response.data };
    } catch (error) {
      state.pending.delete(id);
      renderCurrentRoute({ preserveScroll: true });
      throw error;
    }
  }

  function confirmPendingEvent(eventId) {
    let matched = false;
    for (const [id, record] of state.pending.entries()) {
      if (Number(record.eventId) !== Number(eventId) || record.confirmed) continue;
      matched = true;
      record.confirmed = true;
      if (typeof record.resolve === "function") record.resolve(true);
      if (typeof record.onConfirmed === "function") record.onConfirmed(record.responseData);
      state.pending.delete(id);
      toast(`${record.label} confirmed in ledger event #${eventId}.`, "good");
      announce(`${record.label} confirmed.`);
      scheduleProjectionRefresh();
    }
    if (matched) renderCurrentRoute({ preserveScroll: true });
  }

  function parseResources(value) {
    const resources = splitLines(value).map((line) => {
      const parts = line.split("|").map((part) => part.trim());
      if (parts.length !== 3 || !parts.every(Boolean)) {
        throw new Error("Each resource line must use: kind | canonical key | mode.");
      }
      return { kind: parts[0], key: parts[1], mode: parts[2] };
    });
    if (!resources.length) throw new Error("At least one resource is required.");
    return resources;
  }

  function requiredInteger(value, label) {
    const number = Number(value);
    if (!Number.isSafeInteger(number) || number < 0) throw new Error(`${label} must be a non-negative integer.`);
    return number;
  }

  function boundedInteger(value, label, minimum, maximum) {
    const number = requiredInteger(value, label);
    if (number < minimum || number > maximum) throw new Error(`${label} must be between ${minimum} and ${maximum}.`);
    return number;
  }

  function requiredSha256(value, label) {
    const digest = String(value || "").trim().toLowerCase();
    if (!/^[0-9a-f]{64}$/.test(digest)) throw new Error(`${label} must contain exactly 64 hexadecimal characters.`);
    return digest;
  }

  function requiredAgentId(value) {
    const agentId = String(value || "").trim().toLowerCase();
    if (!/^[a-z0-9][a-z0-9._-]{0,63}$/.test(agentId)) throw new Error("Attesting agent ID is invalid.");
    return agentId;
  }

  function sortedUniqueStrings(value) {
    return [...new Set(arrayValue(value).map((item) => String(item).trim().toLowerCase()).filter(Boolean))].sort();
  }

  async function collaborationAuthorizationSha256({ agentId, sessionId, taskId, toolClasses, promptDigest }) {
    if (!window.crypto?.subtle || typeof TextEncoder === "undefined") {
      throw new Error("This browser cannot compute the required authorization SHA-256.");
    }
    const canonical = JSON.stringify({
      agent_id: requiredAgentId(agentId),
      direct_user_prompt_sha256: requiredSha256(promptDigest, "Direct user prompt SHA-256"),
      session_id: String(sessionId || "").trim(),
      task_id: String(taskId || "").trim(),
      tool_classes: sortedUniqueStrings(toolClasses)
    });
    const digest = await window.crypto.subtle.digest("SHA-256", new TextEncoder().encode(canonical));
    return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("");
  }

  function requiredList(value, message) {
    const values = splitList(value);
    if (!values.length) throw new Error(message);
    return values;
  }

  function mergedThreads() {
    const map = new Map();
    for (const thread of state.data.threads) {
      const id = entityId(thread, "thread");
      if (id) map.set(id, thread);
    }
    for (const message of state.data.inbox) {
      const id = String(message.thread_id || "");
      if (!id || map.has(id)) continue;
      map.set(id, {
        thread_id: id,
        title: message.thread_title || `Thread ${shortId(id)}`,
        participants: arrayValue(message.recipients)
      });
    }
    return Array.from(map.values()).sort((a, b) => {
      const aTime = newestThreadTime(a);
      const bTime = newestThreadTime(b);
      return bTime - aTime;
    });
  }

  function newestThreadTime(thread) {
    const messages = messagesForThread(entityId(thread, "thread"));
    const source = messages[messages.length - 1]?.created_at || thread.last_message_at || thread.updated_at || thread.created_at;
    const time = new Date(source || 0).getTime();
    return Number.isFinite(time) ? time : 0;
  }

  function messagesForThread(threadId) {
    const detail = state.data.threadDetails.get(threadId);
    const records = [
      ...state.data.inbox.filter((message) => String(message.thread_id) === String(threadId)),
      ...detailMessages(detail)
    ];
    return uniqueById(records, "message").sort((a, b) => {
      const aEvent = numberOrNull(a.event_id);
      const bEvent = numberOrNull(b.event_id);
      if (aEvent !== null && bEvent !== null) return aEvent - bEvent;
      return new Date(a.created_at || a.occurred_at || 0) - new Date(b.created_at || b.occurred_at || 0);
    });
  }

  function detailMessages(detail) {
    return collection(detail, ["messages", "entries", "items"]);
  }

  function threadTitle(thread) {
    return thread?.title || thread?.subject || `Thread ${shortId(entityId(thread, "thread"))}`;
  }

  function participants(thread) {
    return arrayValue(thread?.participants || thread?.participant_ids || thread?.agents);
  }

  function defaultRecipients(thread) {
    const own = new Set([state.config.agentId, state.config.displayIdentity].filter(Boolean));
    return participants(thread).filter((participant) => !own.has(participant));
  }

  function unreadForThread(threadId, thread) {
    const direct = numberOrNull(thread.unread_count);
    if (direct !== null) return direct;
    const unread = state.snapshot?.unread_counts;
    if (unread && typeof unread === "object") return Number(unread[threadId]) || 0;
    return 0;
  }

  function messageBody(message) {
    const body = message?.body ?? message?.text ?? message?.content ?? "";
    if (typeof body === "string") return body;
    return prettyJson(body);
  }

  function taskState(task) {
    return String(task?.state || task?.status || "proposed").toLowerCase();
  }

  function windowEffectiveState(windowRecord) {
    const explicit = String(windowRecord?.effective_state || "").toLowerCase();
    if (explicit) return explicit;
    const lifecycle = String(windowRecord?.lifecycle_state || "pending").toLowerCase();
    if (lifecycle === "armed") return "active";
    if (lifecycle === "closed") {
      return windowRecord?.close_reason === "expired" || windowRecord?.expires_at ? "expired" : "closed";
    }
    return lifecycle;
  }

  function windowStateTone(stateName) {
    const value = String(stateName || "").toLowerCase();
    if (value === "active") return "good";
    if (["pending", "suspended"].includes(value)) return "warn";
    if (["expired", "revoked", "closed"].includes(value)) return "danger";
    return "neutral";
  }

  function windowParticipants(windowRecord) {
    if (Array.isArray(windowRecord?.participants) && windowRecord.participants.length) return windowRecord.participants;
    if (Array.isArray(windowRecord?.attestations) && windowRecord.attestations.length) return windowRecord.attestations;
    return arrayValue(windowRecord?.assignees).map((agentId) => ({ agent_id: agentId }));
  }

  function attestingAgent(windowRecord) {
    const sessionId = String(state.config.sessionId || "");
    const participant = windowParticipants(windowRecord).find((item) => String(item.session_id || "") === sessionId);
    return String(participant?.agent_id || state.config.agentId || state.config.displayIdentity || "").toLowerCase();
  }

  function windowRemainingSeconds(windowRecord) {
    const returned = numberOrNull(windowRecord?.remaining_seconds);
    if (returned !== null) return Math.max(0, returned);
    if (!windowRecord?.expires_at) return null;
    const expiry = new Date(windowRecord.expires_at).getTime();
    if (!Number.isFinite(expiry)) return null;
    return Math.max(0, Math.ceil((expiry - Date.now()) / 1000));
  }

  function formatRemainingSeconds(value) {
    const seconds = numberOrNull(value);
    if (seconds === null) return "hard lifetime not active";
    if (seconds <= 0) return "hard lifetime elapsed";
    const minutes = Math.floor(seconds / 60);
    const remainder = seconds % 60;
    return minutes ? `${minutes}m ${remainder}s remaining` : `${remainder}s remaining`;
  }

  function resourceItems(claim) {
    if (Array.isArray(claim?.resources)) return claim.resources;
    if (claim?.resource && typeof claim.resource === "object") return [claim.resource];
    if (claim?.resource_key || claim?.key) {
      return [{ kind: claim.resource_kind || claim.kind, key: claim.resource_key || claim.key, mode: claim.mode }];
    }
    return [];
  }

  function canonicalKey(resource) {
    const key = String(resource?.key || resource?.resource_key || "");
    const kind = String(resource?.kind || resource?.resource_kind || "");
    const mode = String(resource?.mode || "exclusive");
    const full = key.startsWith(`${kind}:`) || !kind ? key : `${kind}:${key}`;
    return `${full || "key not returned"} · ${mode}`;
  }

  function collection(data, keys = []) {
    if (Array.isArray(data)) return data;
    if (!data || typeof data !== "object") return [];
    for (const key of keys) {
      if (Array.isArray(data[key])) return data[key];
    }
    if (data.data && data.data !== data) return collection(data.data, keys);
    return [];
  }

  function arrayValue(value) {
    if (Array.isArray(value)) return value.map((item) => {
      if (typeof item === "string" || typeof item === "number") return String(item);
      return item?.display_name || item?.agent_id || item?.title || item?.key || prettyJson(item);
    }).filter(Boolean);
    if (value === null || value === undefined || value === "") return [];
    return [String(value)];
  }

  function splitList(value) {
    return String(value || "").split(",").map((part) => part.trim()).filter(Boolean);
  }

  function splitLines(value) {
    return String(value || "").split(/\r?\n/).map((line) => line.trim()).filter(Boolean);
  }

  function uniqueById(records, kind) {
    const map = new Map();
    records.forEach((record, index) => {
      const id = entityId(record, kind) || `${kind}-${index}-${record.created_at || ""}`;
      map.set(id, record);
    });
    return Array.from(map.values());
  }

  function entityId(entity, kind) {
    if (!entity || typeof entity !== "object") return "";
    const candidates = {
      thread: ["thread_id", "id"],
      message: ["message_id", "id", "event_uuid"],
      task: ["task_id", "id"],
      agent: ["agent_id", "id"],
      claim: ["claim_set_id", "claim_id", "id"],
      window: ["window_id", "id"],
      approval: ["approval_id", "id"],
      artifact: ["artifact_id", "id"],
      event: ["event_id", "event_uuid", "id"]
    };
    for (const key of candidates[kind] || ["id"]) {
      if (entity[key] !== undefined && entity[key] !== null) return String(entity[key]);
    }
    return "";
  }

  function newestAuditId() {
    return state.data.audit.reduce((max, item) => Math.max(max, numberOrNull(item.event_id) || 0), 0);
  }

  function eventSummary(event) {
    const payload = event.payload;
    if (typeof payload?.summary === "string") return payload.summary;
    if (typeof payload?.title === "string") return payload.title;
    if (event.task_id) return `Task ${shortId(event.task_id)}`;
    if (event.thread_id) return `Thread ${shortId(event.thread_id)}`;
    return "Inspect envelope";
  }

  function docketNumber(task, index) {
    const event = numberOrNull(task.created_event_id || task.event_id);
    if (event !== null) return `#${event}`;
    const id = entityId(task, "task");
    return id ? shortId(id) : String(index + 1).padStart(3, "0");
  }

  function statusTone(status) {
    const value = String(status || "").toLowerCase();
    if (["complete", "verified", "accepted", "claimed"].includes(value)) return "good";
    if (["blocked", "needs_reconciliation", "review_ready", "proposed"].includes(value)) return "warn";
    if (["failed", "cancelled"].includes(value)) return "danger";
    return "neutral";
  }

  function priorityTone(priority) {
    const value = String(priority || "").toLowerCase();
    if (value === "urgent" || value === "critical") return "danger";
    if (value === "high") return "warn";
    return "neutral";
  }

  function valueText(value) {
    if (Array.isArray(value)) return value.map((item) => typeof item === "string" ? item : prettyJson(item)).join("\n");
    if (value && typeof value === "object") return prettyJson(value);
    return String(value ?? "Not returned");
  }

  function prettyJson(value) {
    try {
      return JSON.stringify(value, null, 2);
    } catch (_error) {
      return String(value);
    }
  }

  function humanize(value) {
    return String(value || "")
      .replace(/[_-]+/g, " ")
      .replace(/\b\w/g, (letter) => letter.toUpperCase());
  }

  function numberOrNull(value) {
    if (value === "" || value === null || value === undefined) return null;
    const number = Number(value);
    return Number.isFinite(number) ? number : null;
  }

  function formatDateTime(value) {
    if (!value) return "Not returned";
    const date = new Date(value);
    if (!Number.isFinite(date.getTime())) return String(value);
    return new Intl.DateTimeFormat(undefined, {
      dateStyle: "medium",
      timeStyle: "short"
    }).format(date);
  }

  function shortDate(value) {
    if (!value) return "—";
    const date = new Date(value);
    if (!Number.isFinite(date.getTime())) return "—";
    const today = new Date();
    if (date.toDateString() === today.toDateString()) {
      return new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit" }).format(date);
    }
    return new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric" }).format(date);
  }

  function formatBytes(value) {
    const bytes = numberOrNull(value);
    if (bytes === null) return "size not returned";
    if (bytes < 1024) return `${bytes} B`;
    const units = ["KB", "MB", "GB", "TB"];
    let amount = bytes / 1024;
    let unit = 0;
    while (amount >= 1024 && unit < units.length - 1) {
      amount /= 1024;
      unit += 1;
    }
    return `${amount >= 10 ? amount.toFixed(0) : amount.toFixed(1)} ${units[unit]}`;
  }

  function shortId(value) {
    const text = String(value || "");
    if (!text) return "—";
    return text.length > 12 ? `${text.slice(0, 8)}…${text.slice(-3)}` : text;
  }

  function escapeHtml(value) {
    return String(value ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#039;");
  }

  function escapeAttr(value) {
    return escapeHtml(value);
  }

  function cssEscape(value) {
    if (window.CSS?.escape) return window.CSS.escape(String(value));
    return String(value).replace(/[^a-zA-Z0-9_-]/g, "\\$&");
  }

  function randomId() {
    if (window.crypto?.randomUUID) return window.crypto.randomUUID();
    const bytes = new Uint8Array(16);
    window.crypto.getRandomValues(bytes);
    return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
  }

  function errorMessage(error) {
    if (error instanceof ApiError) {
      return error.code ? `${error.message} [${error.code}]` : error.message;
    }
    return error?.message || "An unexpected error occurred.";
  }

  function toast(message, tone = "") {
    const item = document.createElement("div");
    item.className = `toast ${tone}`;
    item.setAttribute("role", tone === "error" ? "alert" : "status");
    item.textContent = message;
    elements.toastRegion.appendChild(item);
    window.setTimeout(() => item.remove(), 6500);
  }

  function announce(message) {
    elements.announcer.textContent = "";
    window.setTimeout(() => {
      elements.announcer.textContent = message;
    }, 20);
  }

  function delay(milliseconds) {
    return new Promise((resolve) => window.setTimeout(resolve, milliseconds));
  }
}());
