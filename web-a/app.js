const API_A = "http://localhost:8001";
let currentUser = sessionStorage.getItem("ui_a_user") || "";
let categoriesCache = [];
let complaintsCache = [];
let activeStatusFilter = "ALL";
let autoSyncEnabled = true;
let syncTimer = null;

function initTheme() {
    const saved = localStorage.getItem("ui_a_theme") || "light";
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
    localStorage.setItem("ui_a_theme", next);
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

function init() {
    initTheme();
    if (currentUser) {
        document.body.classList.remove("auth-mode");
        document.getElementById("loginSection").classList.add("hidden");
        document.getElementById("appSection").classList.remove("hidden");
        document.getElementById("userBar").classList.remove("hidden");
        document.getElementById("loggedUserText").textContent = currentUser;
        loadCategories();
        loadComplaints();
        startAutoSync();
    } else {
        document.body.classList.add("auth-mode");
    }
}

function login(e) {
    if (e) e.preventDefault();
    const name = document.getElementById("loginName").value.trim();
    if (!name) {
        showToast("Isi nama pelapor terlebih dahulu.", "error");
        return;
    }
    currentUser = name;
    sessionStorage.setItem("ui_a_user", currentUser);
    init();
}

function logout() {
    sessionStorage.removeItem("ui_a_user");
    if (syncTimer) clearInterval(syncTimer);
    location.reload();
}

function switchTab(tabId, btn) {
    ["formTab", "listTab", "detailTab"].forEach((id) => {
        document.getElementById(id).classList.add("hidden");
    });
    document.querySelectorAll(".tab-btn").forEach((b) => {
        b.classList.remove("active");
        b.setAttribute("aria-selected", "false");
    });
    document.getElementById(tabId).classList.remove("hidden");
    if (btn) {
        btn.classList.add("active");
        btn.setAttribute("aria-selected", "true");
    }
    if (tabId === "listTab") {
        loadComplaints();
    }
}

function startAutoSync() {
    if (syncTimer) clearInterval(syncTimer);
    syncTimer = setInterval(() => {
        if (autoSyncEnabled && currentUser) {
            loadComplaints();
        }
    }, 4000);
}

function toggleAutoSync() {
    autoSyncEnabled = !autoSyncEnabled;
    const btn = document.getElementById("toggleAutoSyncBtn");
    const dot = document.getElementById("syncDot");
    const text = document.getElementById("syncText");
    if (autoSyncEnabled) {
        btn.textContent = "Jeda Sync";
        dot.classList.remove("paused");
        text.textContent = "Sinkronisasi otomatis aktif (4 detik)";
        loadComplaints(true);
    } else {
        btn.textContent = "Lanjutkan Sync";
        dot.classList.add("paused");
        text.textContent = "Sinkronisasi otomatis dijeda";
    }
}

async function loadCategories() {
    const select = document.getElementById("categorySelect");
    const catalog = document.getElementById("categoryCatalog");
    catalog.innerHTML = `<div class="empty-state compact"><p class="muted-text">Memuat katalog layanan dari Bengkel B...</p></div>`;

    try {
        const res = await fetch(`${API_A}/v1/categories`);
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Gagal mengambil kategori dari Aplikasi B.");

        categoriesCache = data.items || [];
        if (categoriesCache.length === 0) {
            select.innerHTML = `<option value="">Belum ada kategori tersedia</option>`;
            catalog.innerHTML = `<div class="empty-state compact"><p class="muted-text">Katalog kategori kosong.</p></div>`;
            return;
        }

        select.innerHTML = categoriesCache
            .map((c) => `<option value="${c.code}">${c.code} - ${c.name} (Teknisi tersedia: ${c.available_technicians})</option>`)
            .join("");

        renderCatalogCards(select.value);
    } catch (err) {
        select.innerHTML = `<option value="">Gagal terhubung ke Bengkel B</option>`;
        catalog.innerHTML = `
            <div class="alert error">
                <strong>Gagal memuat katalog:</strong> ${err.message}<br />
                <button type="button" class="btn btn-secondary btn-sm" style="margin-top:10px;" onclick="loadCategories()">Coba Lagi</button>
            </div>
        `;
    }
}

function renderCatalogCards(selectedCode) {
    const catalog = document.getElementById("categoryCatalog");
    catalog.innerHTML = categoriesCache
        .map((c) => {
            const isSelected = c.code === selectedCode;
            return `
                <button type="button" class="cat-card ${isSelected ? "selected" : ""}" aria-pressed="${isSelected}" onclick="selectCategoryFromCatalog('${c.code}')">
                    <div class="cat-card-top">
                        <span class="cat-code">${c.code}</span>
                        <span class="cat-meta">SLA ${c.sla_hours} jam</span>
                    </div>
                    <div class="cat-name">${c.name}</div>
                    <div class="cat-meta">${c.unit_name}</div>
                    <div class="cat-meta">Teknisi siap: <strong>${c.available_technicians}</strong></div>
                </button>
            `;
        })
        .join("");
}

function selectCategoryFromCatalog(code) {
    const select = document.getElementById("categorySelect");
    select.value = code;
    renderCatalogCards(code);
    showToast(`Kategori ${code} dipilih di formulir.`, "info");
}

function syncCatalogSelection(code) {
    renderCatalogCards(code);
}

function fillSimulateInvalid() {
    const desc = document.getElementById("descInput");
    desc.value = "SIMULATE_INVALID: Simulasi pesan rusak untuk pengujian Dead Letter Queue.";
    desc.focus();
    showToast("Kata kunci SIMULATE_INVALID ditambahkan ke deskripsi.", "info");
}

async function submitComplaint(e) {
    e.preventDefault();
    const feedback = document.getElementById("formFeedback");
    const submitBtn = document.getElementById("submitBtn");
    submitBtn.disabled = true;
    feedback.innerHTML = `<div class="alert info">Memeriksa kelayakan via gRPC ke Bengkel B...</div>`;

    const payload = {
        reporter_name: currentUser,
        category_code: document.getElementById("categorySelect").value,
        location: document.getElementById("locationInput").value,
        priority: document.getElementById("priorityInput").value,
        description: document.getElementById("descInput").value
    };

    try {
        const res = await fetch(`${API_A}/v1/complaints`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload)
        });
        const data = await res.json();
        if (!res.ok) {
            feedback.innerHTML = `<div class="alert error"><strong>Gagal:</strong> ${data.detail}</div>`;
            return;
        }
        feedback.innerHTML = `
            <div class="alert success">
                <strong>Berhasil (HTTP 202)!</strong> Tiket <code>${data.transaction_id}</code> dicatat.<br />
                Correlation ID: <code>${data.correlation_id}</code><br />
                Hasil gRPC Check: ${data.eligibility.reason}
            </div>
        `;
        document.getElementById("descInput").value = "";
        showToast(`Pengaduan ${data.transaction_id} berhasil dikirim.`, "success");
        loadComplaints();
    } catch {
        feedback.innerHTML = `<div class="alert error">Terjadi gangguan jaringan ke Aplikasi A (${API_A}).</div>`;
    } finally {
        submitBtn.disabled = false;
    }
}

function setStatusFilter(status, btn) {
    activeStatusFilter = status;
    document.querySelectorAll("#statusFilterGroup .chip").forEach((c) => c.classList.remove("active"));
    if (btn) btn.classList.add("active");
    renderComplaints();
}

async function loadComplaints(manual = false) {
    if (!currentUser) return;
    const syncText = document.getElementById("syncText");
    const syncDot = document.getElementById("syncDot");

    try {
        const res = await fetch(`${API_A}/v1/complaints`);
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Gagal memuat daftar pengaduan.");

        complaintsCache = data.items || [];
        document.getElementById("tabListCount").textContent = String(complaintsCache.length);
        renderComplaints();

        const now = new Date().toLocaleTimeString("id-ID", { hour12: false });
        if (autoSyncEnabled) {
            syncDot.classList.remove("error");
            syncText.textContent = `Terakhir sinkron: ${now}`;
        }
        if (manual) showToast("Daftar pengaduan diperbarui.", "success");
    } catch (err) {
        syncDot.classList.add("error");
        syncText.textContent = "Gangguan koneksi saat sinkronisasi";
        document.getElementById("complaintsStateBox").innerHTML = `
            <div class="alert error">
                <strong>Gagal memuat data:</strong> ${err.message}
            </div>
        `;
    }
}

function renderComplaints() {
    const query = (document.getElementById("searchInput").value || "").trim().toLowerCase();
    const tbody = document.getElementById("complaintsTableBody");
    const mobileList = document.getElementById("complaintsCardList");
    const stateBox = document.getElementById("complaintsStateBox");

    const filtered = complaintsCache.filter((item) => {
        const matchStatus = activeStatusFilter === "ALL" || item.status === activeStatusFilter;
        const matchQuery =
            !query ||
            (item.ticket_id || "").toLowerCase().includes(query) ||
            (item.correlation_id || "").toLowerCase().includes(query) ||
            (item.location || "").toLowerCase().includes(query) ||
            (item.category_code || "").toLowerCase().includes(query);
        return matchStatus && matchQuery;
    });

    if (complaintsCache.length === 0) {
        tbody.innerHTML = "";
        mobileList.innerHTML = "";
        stateBox.innerHTML = `
            <div class="empty-state">
                <p class="empty-title">Belum ada pengaduan tercatat</p>
                <p class="muted-text">Buat pengaduan pertama di tab Katalog &amp; Buat Pengaduan untuk melihat daftar tiket di sini.</p>
            </div>
        `;
        return;
    }

    if (filtered.length === 0) {
        tbody.innerHTML = "";
        mobileList.innerHTML = "";
        stateBox.innerHTML = `
            <div class="empty-state">
                <p class="empty-title">Tidak ada tiket yang cocok</p>
                <p class="muted-text">Ubah kata kunci pencarian atau pilih filter status "Semua".</p>
            </div>
        `;
        return;
    }

    stateBox.innerHTML = "";
    tbody.innerHTML = filtered
        .map(
            (item) => `
            <tr>
                <td>
                    <div class="id-cell">
                        <code>${item.ticket_id}</code>
                        <button type="button" class="btn-copy" onclick="copyToClipboard('${item.ticket_id}', 'Ticket ID')" aria-label="Salin Ticket ID ${item.ticket_id}">Salin</button>
                    </div>
                </td>
                <td>
                    <div class="id-cell">
                        <code>${item.correlation_id}</code>
                        <button type="button" class="btn-copy" onclick="copyToClipboard('${item.correlation_id}', 'Correlation ID')" aria-label="Salin Correlation ID ${item.correlation_id}">Salin</button>
                    </div>
                </td>
                <td><strong>${item.category_code}</strong><br /><small class="muted-text">${item.location}</small></td>
                <td><span class="badge badge-${item.status}">${item.status}</span></td>
                <td>${item.assigned_technician || "-"}</td>
                <td><button type="button" class="btn btn-secondary btn-sm" onclick="viewTicketDetail('${item.ticket_id}')">Lihat Timeline</button></td>
            </tr>
        `
        )
        .join("");

    mobileList.innerHTML = filtered
        .map(
            (item) => `
            <article class="ticket-mobile-card">
                <div class="ticket-mobile-head">
                    <div>
                        <div class="id-cell">
                            <code>${item.ticket_id}</code>
                            <button type="button" class="btn-copy" onclick="copyToClipboard('${item.ticket_id}', 'Ticket ID')">Salin</button>
                        </div>
                        <small class="muted-text">Corr: <code>${item.correlation_id}</code></small>
                    </div>
                    <span class="badge badge-${item.status}">${item.status}</span>
                </div>
                <div>
                    <strong>${item.category_code}</strong>: ${item.location}<br />
                    <small class="muted-text">Teknisi: ${item.assigned_technician || "-"}</small>
                </div>
                <button type="button" class="btn btn-secondary btn-block" onclick="viewTicketDetail('${item.ticket_id}')">Lihat Timeline</button>
            </article>
        `
        )
        .join("");
}

function renderStepper(status) {
    const steps = ["PENDING", "ASSIGNED", "IN_PROGRESS", "COMPLETED"];
    if (status === "REJECTED") {
        return `
            <div class="alert error" style="margin-bottom:20px;">
                <strong>Status Tiket: REJECTED.</strong> Tiket ini ditolak dan tidak melanjutkan ke tahap perbaikan.
            </div>
        `;
    }
    const currentIdx = steps.indexOf(status);
    return `
        <div class="stepper" role="list" aria-label="Progres Status Tiket">
            ${steps
                .map((step, idx) => {
                    let cls = "";
                    if (currentIdx > idx || status === "COMPLETED") cls = "done";
                    else if (currentIdx === idx) cls = "current";
                    return `
                        <div class="step-item ${cls}" role="listitem">
                            <span class="step-num">${idx + 1}</span>
                            <span class="step-label">${step}</span>
                        </div>
                    `;
                })
                .join("")}
        </div>
    `;
}

async function viewTicketDetail(ticketId) {
    const detailBtn = document.getElementById("tabBtnDetail");
    switchTab("detailTab", detailBtn);
    const box = document.getElementById("ticketDetailBox");
    box.innerHTML = `<div class="empty-state compact"><p class="muted-text">Memuat detail tiket ${ticketId}...</p></div>`;

    try {
        const res = await fetch(`${API_A}/v1/complaints/${ticketId}`);
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Gagal memuat detail tiket.");

        const t = data.ticket;
        const timeline = data.timeline || [];

        box.innerHTML = `
            ${renderStepper(t.status)}
            <div class="detail-summary">
                <div>
                    <span class="detail-field-label">Ticket ID</span>
                    <div class="id-cell">
                        <code class="detail-field-value">${t.ticket_id}</code>
                        <button type="button" class="btn-copy" onclick="copyToClipboard('${t.ticket_id}', 'Ticket ID')">Salin</button>
                    </div>
                </div>
                <div>
                    <span class="detail-field-label">Correlation ID</span>
                    <div class="id-cell">
                        <code class="detail-field-value">${t.correlation_id}</code>
                        <button type="button" class="btn-copy" onclick="copyToClipboard('${t.correlation_id}', 'Correlation ID')">Salin</button>
                    </div>
                </div>
                <div>
                    <span class="detail-field-label">Status Saat Ini</span>
                    <span class="badge badge-${t.status}">${t.status}</span>
                </div>
                <div>
                    <span class="detail-field-label">Pelapor</span>
                    <span class="detail-field-value">${t.reporter_name}</span>
                </div>
                <div>
                    <span class="detail-field-label">Lokasi</span>
                    <span class="detail-field-value">${t.location}</span>
                </div>
                <div>
                    <span class="detail-field-label">Teknisi Ditugaskan</span>
                    <span class="detail-field-value">${t.assigned_technician || "-"}</span>
                </div>
                <div style="grid-column: 1 / -1;">
                    <span class="detail-field-label">Deskripsi Keluhan</span>
                    <span class="detail-field-value">${t.description}</span>
                </div>
            </div>

            <h3>Riwayat Perubahan Status (Aggregate Version: v${t.aggregate_version})</h3>
            ${
                timeline.length === 0
                    ? `<div class="empty-state compact"><p class="muted-text">Belum ada event tercatat untuk tiket ini.</p></div>`
                    : `<div class="timeline-list">
                        ${timeline
                            .map(
                                (ev) => `
                            <div class="timeline-item">
                                <div class="timeline-top">
                                    <div>
                                        <strong>[v${ev.aggregate_version}]</strong>
                                        <span class="badge badge-${ev.status}">${ev.status}</span>
                                    </div>
                                    <small class="muted-text">${ev.occurred_at}</small>
                                </div>
                                <p style="margin: 6px 0;">${ev.note}</p>
                                <div class="id-cell">
                                    <small class="muted-text">Event ID: <code>${ev.event_id}</code></small>
                                    <button type="button" class="btn-copy" onclick="copyToClipboard('${ev.event_id}', 'Event ID')">Salin</button>
                                </div>
                            </div>
                        `
                            )
                            .join("")}
                    </div>`
            }
        `;
    } catch (err) {
        box.innerHTML = `<div class="alert error"><strong>Gagal memuat detail:</strong> ${err.message}</div>`;
    }
}

async function triggerKafkaReplay() {
    const box = document.getElementById("replayResultBox");
    const btn = document.getElementById("replayBtn");
    btn.disabled = true;
    box.innerHTML = `<div class="alert info">Menjalankan replay event Kafka ke read model terpisah...</div>`;

    try {
        const res = await fetch(`${API_A}/v1/admin/kafka-replay`, { method: "POST" });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail || "Gagal menjalankan Kafka Replay.");

        const rows = data.reconstructed_tickets || [];
        box.innerHTML = `
            <div class="alert success" style="margin-bottom:16px;">
                <strong>${data.message}</strong><br />
                Consumer Group Baru: <code>${data.consumer_group_used}</code> |
                Total Event Dibaca: <strong>${data.total_events_replayed}</strong>
            </div>
            ${
                rows.length === 0
                    ? `<div class="empty-state compact"><p class="muted-text">Belum ada event tiket di topik Kafka untuk direkonstruksi.</p></div>`
                    : `<div class="table-responsive">
                        <table class="data-table">
                            <thead>
                                <tr>
                                    <th>Ticket ID</th>
                                    <th>Correlation ID</th>
                                    <th>Status Hasil Replay</th>
                                    <th>Versi</th>
                                    <th>Aksi</th>
                                </tr>
                            </thead>
                            <tbody>
                                ${rows
                                    .map(
                                        (r) => `
                                    <tr>
                                        <td><code>${r.ticket_id}</code></td>
                                        <td><code>${r.correlation_id}</code></td>
                                        <td><span class="badge badge-${r.latest_status}">${r.latest_status}</span></td>
                                        <td>v${r.aggregate_version}</td>
                                        <td><button type="button" class="btn btn-secondary btn-sm" onclick="viewTicketDetail('${r.ticket_id}')">Lihat Detail</button></td>
                                    </tr>
                                `
                                    )
                                    .join("")}
                            </tbody>
                        </table>
                    </div>`
            }
        `;
        showToast("Kafka Replay selesai dijalankan.", "success");
    } catch (err) {
        box.innerHTML = `<div class="alert error"><strong>Replay gagal:</strong> ${err.message}</div>`;
    } finally {
        btn.disabled = false;
    }
}

init();
