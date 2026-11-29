const API_B = "http://localhost:8002";
let operatorToken = sessionStorage.getItem("ui_b_token") || "";
let workOrdersCache = [];
let dlqCache = [];
let activeStatusFilter = "ALL";
let activeTechFilter = "";
let syncTimer = null;

function initTheme() {
    const saved = localStorage.getItem("ui_b_theme") || "light";
    applyTheme(saved);
}

function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    const sun = document.getElementById("themeIconSun");
    const moon = document.getElementById("themeIconMoon");
    if (sun && moon) {
        sun.classList.toggle("hidden", theme === "light");
        moon.classList.toggle("hidden", theme === "dark");
    }
}

function toggleTheme() {
    const current = document.documentElement.getAttribute("data-theme") || "light";
    const next = current === "light" ? "dark" : "light";
    localStorage.setItem("ui_b_theme", next);
    applyTheme(next);
}

function showToast(message, type = "info") {
    const container = document.getElementById("toastContainer");
    const toast = document.createElement("div");
    toast.className = `toast ${type}`;
    toast.textContent = message;
    container.appendChild(toast);
    setTimeout(() => {
        toast.remove();
    }, 3200);
}

async function copyToClipboard(text, label) {
    try {
        await navigator.clipboard.writeText(text);
        showToast(`${label} disalin: ${text}`, "success");
    } catch {
        showToast("Gagal menyalin ke clipboard.", "error");
    }
}

async function loginOperator(e) {
    if (e) e.preventDefault();
    const token = document.getElementById("tokenInput").value.trim();
    const errBox = document.getElementById("loginError");
    const loginBtn = document.getElementById("loginBtn");
    errBox.innerHTML = "";
    loginBtn.disabled = true;

    try {
        const res = await fetch(`${API_B}/v1/operator/worker/status`, {
            headers: { "X-Operator-Token": token }
        });
        if (!res.ok) {
            errBox.innerHTML = `<div class="alert error">Token operator salah. Periksa nilai <code>OPERATOR_TOKEN</code> di file <code>.env</code>.</div>`;
            return;
        }
        operatorToken = token;
        sessionStorage.setItem("ui_b_token", token);
        showDashboard();
    } catch {
        errBox.innerHTML = `<div class="alert error">Tidak dapat terhubung ke Aplikasi B (${API_B}).</div>`;
    } finally {
        loginBtn.disabled = false;
    }
}

function logout() {
    sessionStorage.removeItem("ui_b_token");
    if (syncTimer) clearInterval(syncTimer);
    location.reload();
}

function toggleTokenVisibility() {
    const input = document.getElementById("tokenInput");
    const btn = document.getElementById("toggleTokenBtn");
    const iconShow = document.getElementById("eyeIconShow");
    const iconHide = document.getElementById("eyeIconHide");
    if (!input || !btn) return;

    const showing = input.type === "text";
    input.type = showing ? "password" : "text";
    btn.setAttribute("aria-pressed", String(!showing));
    btn.setAttribute("aria-label", showing ? "Tampilkan token" : "Sembunyikan token");
    if (iconShow && iconHide) {
        iconShow.classList.toggle("hidden", !showing);
        iconHide.classList.toggle("hidden", showing);
    }
}

function showDashboard() {
    document.body.classList.remove("auth-mode");
    document.getElementById("loginBox").classList.add("hidden");
    document.getElementById("dashboardBox").classList.remove("hidden");
    document.getElementById("operatorBar").classList.remove("hidden");
    refreshAll();
    if (syncTimer) clearInterval(syncTimer);
    syncTimer = setInterval(() => refreshAll(), 4000);
}

function setStatusFilter(status, btn) {
    activeStatusFilter = status;
    document.querySelectorAll("#woStatusFilterGroup .chip").forEach((c) => c.classList.remove("active"));
    if (btn) btn.classList.add("active");
    renderWorkOrders();
}

function toggleTechnicianFilter(techName) {
    activeTechFilter = activeTechFilter === techName ? "" : techName;
    document.getElementById("clearTechFilterBtn").classList.toggle("hidden", !activeTechFilter);
    renderTechnicianWorkload();
    renderWorkOrders();
}

function clearTechnicianFilter() {
    activeTechFilter = "";
    document.getElementById("clearTechFilterBtn").classList.add("hidden");
    renderTechnicianWorkload();
    renderWorkOrders();
}

async function refreshAll(manual = false) {
    if (!operatorToken) return;
    const headers = { "X-Operator-Token": operatorToken };
    const syncDot = document.getElementById("syncDot");
    const syncText = document.getElementById("syncText");

    try {
        const [woRes, workerRes, dlqRes] = await Promise.all([
            fetch(`${API_B}/v1/work-orders`, { headers }),
            fetch(`${API_B}/v1/operator/worker/status`, { headers }),
            fetch(`${API_B}/v1/operator/dead-letters`, { headers })
        ]);

        if (!woRes.ok || !workerRes.ok || !dlqRes.ok) {
            throw new Error("Gagal mengambil data operasional dari Aplikasi B.");
        }

        const woData = await woRes.json();
        const workerData = await workerRes.json();
        const dlqData = await dlqRes.json();

        workOrdersCache = woData.items || [];
        dlqCache = dlqData.items || [];

        document.getElementById("statTotal").textContent = String(woData.total ?? workOrdersCache.length);
        document.getElementById("statAssigned").textContent = String(workOrdersCache.filter((i) => i.status === "ASSIGNED").length);
        document.getElementById("statProgress").textContent = String(workOrdersCache.filter((i) => i.status === "IN_PROGRESS").length);
        document.getElementById("statDone").textContent = String(workOrdersCache.filter((i) => i.status === "COMPLETED").length);

        const workerBadge = document.getElementById("statWorkerBadge");
        const workerBanner = document.getElementById("workerBanner");
        const state = workerData.worker_state || "UNKNOWN";
        workerBadge.textContent = state;
        workerBadge.className = `badge badge-${state}`;
        workerBanner.classList.toggle("is-paused", state === "PAUSED");

        document.getElementById("pauseWorkerBtn").disabled = state === "PAUSED";
        document.getElementById("resumeWorkerBtn").disabled = state === "RUNNING";

        renderTechnicianWorkload();
        renderWorkOrders();
        renderDlq();

        const now = new Date().toLocaleTimeString("id-ID", { hour12: false });
        syncDot.classList.remove("error");
        syncText.textContent = `Terakhir sinkron: ${now}`;
        if (manual) showToast("Data bengkel diperbarui.", "success");
    } catch (err) {
        syncDot.classList.add("error");
        syncText.textContent = "Gangguan koneksi saat sinkronisasi";
        document.getElementById("workOrdersStateBox").innerHTML = `
            <div class="alert error"><strong>Kesalahan:</strong> ${err.message}</div>
        `;
    }
}

function renderTechnicianWorkload() {
    const grid = document.getElementById("technicianWorkloadGrid");
    if (workOrdersCache.length === 0) {
        grid.innerHTML = `<div class="empty-state" style="grid-column:1 / -1;"><p class="muted-text">Belum ada penugasan teknisi karena antrean pekerjaan masih kosong.</p></div>`;
        return;
    }

    const stats = {};
    for (const item of workOrdersCache) {
        const name = item.assigned_technician || "Belum Ditugaskan";
        if (!stats[name]) {
            stats[name] = { assigned: 0, inProgress: 0, completed: 0, total: 0 };
        }
        stats[name].total += 1;
        if (item.status === "ASSIGNED") stats[name].assigned += 1;
        else if (item.status === "IN_PROGRESS") stats[name].inProgress += 1;
        else if (item.status === "COMPLETED") stats[name].completed += 1;
    }

    grid.innerHTML = Object.entries(stats)
        .map(([name, s]) => {
            const isActive = activeTechFilter === name;
            const safeName = name.replace(/'/g, "\\'");
            return `
                <button type="button" class="tech-card ${isActive ? "active" : ""}" aria-pressed="${isActive}" onclick="toggleTechnicianFilter('${safeName}')">
                    <div class="tech-name">${name}</div>
                    <div class="tech-metrics">
                        <span class="tech-pill">Total: ${s.total}</span>
                        <span class="tech-pill">Antre: ${s.assigned}</span>
                        <span class="tech-pill">Proses: ${s.inProgress}</span>
                        <span class="tech-pill">Selesai: ${s.completed}</span>
                    </div>
                </button>
            `;
        })
        .join("");
}

function renderWorkOrders() {
    const query = (document.getElementById("woSearchInput").value || "").trim().toLowerCase();
    const tbody = document.getElementById("workOrdersBody");
    const mobileList = document.getElementById("workOrdersMobileList");
    const stateBox = document.getElementById("workOrdersStateBox");

    const filtered = workOrdersCache.filter((w) => {
        const matchStatus = activeStatusFilter === "ALL" || w.status === activeStatusFilter;
        const matchTech = !activeTechFilter || (w.assigned_technician || "Belum Ditugaskan") === activeTechFilter;
        const matchQuery =
            !query ||
            (w.ticket_id || "").toLowerCase().includes(query) ||
            (w.correlation_id || "").toLowerCase().includes(query) ||
            (w.reporter_name || "").toLowerCase().includes(query) ||
            (w.location || "").toLowerCase().includes(query) ||
            (w.assigned_technician || "").toLowerCase().includes(query);
        return matchStatus && matchTech && matchQuery;
    });

    if (workOrdersCache.length === 0) {
        tbody.innerHTML = "";
        mobileList.innerHTML = "";
        stateBox.innerHTML = `
            <div class="empty-state">
                <p class="empty-title">Belum ada pekerjaan masuk</p>
                <p class="muted-text">Tiket pengaduan dari Aplikasi A akan muncul di sini setelah diproses worker RabbitMQ.</p>
            </div>
        `;
        return;
    }

    if (filtered.length === 0) {
        tbody.innerHTML = "";
        mobileList.innerHTML = "";
        stateBox.innerHTML = `
            <div class="empty-state">
                <p class="empty-title">Tidak ada pekerjaan yang cocok</p>
                <p class="muted-text">Ubah filter status, filter teknisi, atau kata kunci pencarian.</p>
            </div>
        `;
        return;
    }

    stateBox.innerHTML = "";
    tbody.innerHTML = filtered
        .map(
            (w) => `
            <tr>
                <td>
                    <div class="id-cell">
                        <code>${w.ticket_id}</code>
                        <button type="button" class="btn-copy" onclick="copyToClipboard('${w.ticket_id}', 'Ticket ID')">Salin</button>
                    </div>
                </td>
                <td>
                    <div class="id-cell">
                        <code>${w.correlation_id}</code>
                        <button type="button" class="btn-copy" onclick="copyToClipboard('${w.correlation_id}', 'Correlation ID')">Salin</button>
                    </div>
                </td>
                <td>
                    <strong>${w.reporter_name}</strong> (${w.category_code})<br />
                    <small class="muted-text">${w.location}: ${w.description}</small>
                </td>
                <td>${w.assigned_technician || "-"}</td>
                <td><span class="badge badge-${w.status}">${w.status}</span> <small class="muted-text">(v${w.aggregate_version})</small></td>
                <td>
                    <div class="action-group">
                        ${w.status === "ASSIGNED" ? `<button type="button" class="btn btn-blue btn-sm" onclick="updateStatus('${w.ticket_id}', 'IN_PROGRESS')">Mulai Kerjakan</button>` : ""}
                        ${w.status !== "COMPLETED" ? `<button type="button" class="btn btn-green btn-sm" onclick="updateStatus('${w.ticket_id}', 'COMPLETED')">Tandai Selesai</button>` : `<span class="muted-text">Selesai</span>`}
                    </div>
                </td>
            </tr>
        `
        )
        .join("");

    mobileList.innerHTML = filtered
        .map(
            (w) => `
            <article class="wo-mobile-card">
                <div class="wo-mobile-head">
                    <div>
                        <div class="id-cell">
                            <code>${w.ticket_id}</code>
                            <button type="button" class="btn-copy" onclick="copyToClipboard('${w.ticket_id}', 'Ticket ID')">Salin</button>
                        </div>
                        <small class="muted-text">Corr: <code>${w.correlation_id}</code></small>
                    </div>
                    <span class="badge badge-${w.status}">${w.status}</span>
                </div>
                <div>
                    <strong>${w.reporter_name}</strong> (${w.category_code})<br />
                    <small class="muted-text">${w.location}: ${w.description}</small><br />
                    <small class="muted-text">Teknisi: <strong>${w.assigned_technician || "-"}</strong> (v${w.aggregate_version})</small>
                </div>
                <div class="action-group">
                    ${w.status === "ASSIGNED" ? `<button type="button" class="btn btn-blue btn-sm" onclick="updateStatus('${w.ticket_id}', 'IN_PROGRESS')">Mulai Kerjakan</button>` : ""}
                    ${w.status !== "COMPLETED" ? `<button type="button" class="btn btn-green btn-sm" onclick="updateStatus('${w.ticket_id}', 'COMPLETED')">Tandai Selesai</button>` : ""}
                </div>
            </article>
        `
        )
        .join("");
}

function renderDlq() {
    const badge = document.getElementById("dlqCountBadge");
    const tbody = document.getElementById("dlqBody");
    const mobileList = document.getElementById("dlqMobileList");
    const stateBox = document.getElementById("dlqStateBox");

    const count = dlqCache.length;
    badge.textContent = `${count} Pesan Gagal`;
    badge.classList.toggle("zero", count === 0);

    if (count === 0) {
        tbody.innerHTML = "";
        mobileList.innerHTML = "";
        stateBox.innerHTML = `
            <div class="empty-state">
                <p class="empty-title">Dead Letter Queue bersih</p>
                <p class="muted-text">Belum ada pesan gagal. Kirim pengaduan dengan kata kunci <code>SIMULATE_INVALID</code> dari Aplikasi A untuk menguji DLQ.</p>
            </div>
        `;
        return;
    }

    stateBox.innerHTML = "";
    tbody.innerHTML = dlqCache
        .map(
            (d) => `
            <tr>
                <td>${d.failed_at}</td>
                <td>
                    <div class="id-cell">
                        <code>${d.message_id}</code>
                        <button type="button" class="btn-copy" onclick="copyToClipboard('${d.message_id}', 'Message ID')">Salin</button>
                    </div>
                </td>
                <td>
                    <div class="id-cell">
                        <code>${d.transaction_id}</code>
                        <button type="button" class="btn-copy" onclick="copyToClipboard('${d.transaction_id}', 'Transaction ID')">Salin</button>
                    </div>
                </td>
                <td class="dlq-reason">${d.reason}</td>
            </tr>
        `
        )
        .join("");

    mobileList.innerHTML = dlqCache
        .map(
            (d) => `
            <article class="wo-mobile-card">
                <div><strong>${d.failed_at}</strong></div>
                <div class="id-cell">
                    <small>Msg: <code>${d.message_id}</code></small>
                    <button type="button" class="btn-copy" onclick="copyToClipboard('${d.message_id}', 'Message ID')">Salin</button>
                </div>
                <div class="id-cell">
                    <small>Tx: <code>${d.transaction_id}</code></small>
                    <button type="button" class="btn-copy" onclick="copyToClipboard('${d.transaction_id}', 'Transaction ID')">Salin</button>
                </div>
                <div class="dlq-reason">${d.reason}</div>
            </article>
        `
        )
        .join("");
}

async function updateStatus(ticketId, status) {
    const note =
        status === "IN_PROGRESS"
            ? "Teknisi sudah tiba di lokasi dan mulai melakukan perbaikan."
            : "Perbaikan fasilitas telah selesai dan diverifikasi.";

    try {
        const res = await fetch(`${API_B}/v1/work-orders/${ticketId}/status`, {
            method: "POST",
            headers: {
                "Content-Type": "application/json",
                "X-Operator-Token": operatorToken
            },
            body: JSON.stringify({ status, note })
        });
        if (!res.ok) {
            const errData = await res.json().catch(() => ({}));
            throw new Error(errData.detail || "Gagal memperbarui status tiket.");
        }
        showToast(`Tiket ${ticketId} diubah ke ${status}.`, "success");
        refreshAll();
    } catch (err) {
        showToast(err.message, "error");
    }
}

async function controlWorker(action) {
    try {
        const res = await fetch(`${API_B}/v1/operator/worker/${action}`, {
            method: "POST",
            headers: { "X-Operator-Token": operatorToken }
        });
        if (!res.ok) {
            const errData = await res.json().catch(() => ({}));
            throw new Error(errData.detail || `Gagal menjalankan ${action} pada worker.`);
        }
        const label = action === "pause" ? "dijeda (PAUSED)" : "diaktifkan (RUNNING)";
        showToast(`Worker RabbitMQ berhasil ${label}.`, "success");
        refreshAll();
    } catch (err) {
        showToast(err.message, "error");
    }
}

initTheme();
if (operatorToken) showDashboard();
