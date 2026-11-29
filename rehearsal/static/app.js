(() => {
  "use strict";

  const $ = (sel, root = document) => root.querySelector(sel);
  const flash = $("#flash");

  const state = { current: null, busy: false };

  function esc(value) {
    return String(value ?? "").replace(/[&<>"']/g, (c) => ({
      "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
    }[c]));
  }

  function notify(kind, message) {
    flash.hidden = false;
    flash.className = `flash ${kind}`;
    flash.textContent = message;
    window.clearTimeout(notify._t);
    notify._t = window.setTimeout(() => { flash.hidden = true; }, 7000);
  }

  async function api(path, payload) {
    const res = await fetch(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload || {}),
    });
    const body = await res.json().catch(() => ({}));
    if (body.state) render(body.state);
    if (!res.ok || !body.ok) {
      notify("err", body.error || `请求失败（HTTP ${res.status}）`);
      return null;
    }
    return body.state;
  }

  function activeRollout() {
    const r = state.current?.rollout;
    return r && (r.phase === "in_progress" || r.phase === "paused") ? r : null;
  }

  async function action(name, payload) {
    if (state.busy) return;
    state.busy = true;
    document.querySelectorAll("button[data-action]").forEach((b) => (b.disabled = true));
    try {
      const result = await api(`/api/${name}`, payload);
      if (result && name === "reset") notify("ok", "演练环境已重置");
    } finally {
      state.busy = false;
      document.querySelectorAll("button[data-action]").forEach((b) => (b.disabled = false));
      syncButtons();
    }
  }

  function syncButtons() {
    const r = activeRollout();
    const upgradeBtn = $("#upgrade-submit");
    if (upgradeBtn) upgradeBtn.disabled = !!r;
    const rollbackBtn = $("#rollback-btn");
    if (rollbackBtn) rollbackBtn.disabled = !state.current?.baseline_image || r?.kind === "rollback";
    document.querySelectorAll('button[data-action="ready"]').forEach((b) => {
      if (!state.current) return;
      const ordinal = Number(b.dataset.ordinal);
      const uid = b.dataset.uid;
      const row = state.current.pods.find((p) => p.ordinal === ordinal);
      b.disabled = !(row?.pod?.can_report_ready && row.pod.uid === uid);
    });
  }

  function rolloutPhaseLabel(r) {
    if (!r) return ["—", ""];
    const kind = r.kind === "upgrade" ? "升级" : "回滚";
    if (r.phase === "completed") return [`${kind} #${r.id} 已完成`, "ok"];
    if (r.phase === "aborted") return [`${kind} #${r.id} 已中止`, "bad"];
    if (r.phase === "paused") return [`${kind} #${r.id} 暂停于拆建之间`, "warn"];
    return [`${kind} #${r.id} 进行中`, "warn"];
  }

  function renderRollout() {
    const r = state.current?.rollout;
    const body = $("#rollout-body");
    const phaseEl = $("#rollout-phase");
    const [label, cls] = rolloutPhaseLabel(r);
    phaseEl.textContent = label;
    phaseEl.className = `pill ${cls}`;

    const note = $("#rollback-note");
    if (note) {
      note.textContent = state.current?.baseline_image
        ? `当前基线：${state.current.baseline_image}；回滚会立即撤销未建成的升级实例。`
        : "尚未发起升级，暂无可回滚的基线。";
    }

    if (!r) {
      body.innerHTML = `<p class="muted">尚无升级。选择目标镜像后开始，重建将按 ${esc(state.current.large_to_small.join(" → "))} 倒序进行。</p>`;
      return;
    }

    const steps = r.targets.map((ordinal) => {
      const done = r.completed.includes(ordinal);
      const active = r.current === ordinal;
      let detail;
      if (done) detail = "已完成";
      else if (active && r.stage === "awaiting_create") detail = "旧 Pod 已拆除，等待建新（可继续或回滚）";
      else if (active && r.stage === "awaiting_ready") detail = "新 Pod 已建，等待就绪回报";
      else if (active) detail = "处理中";
      else detail = "等待中";
      return `
        <div class="step ${active ? "active" : ""} ${done ? "done" : ""}">
          <span class="badge">${ordinal}</span>
          <span class="desc">
            <div class="title">${esc(state.current.statefulset)}-${ordinal}</div>
            <div class="tiny muted">${esc(detail)}</div>
          </span>
          <span class="tiny">${done ? "✓" : active ? "●" : "·"}</span>
        </div>`;
    }).join("");

    const banner = r.stage === "awaiting_create"
      ? `<div class="stage-note"><strong>已停在拆旧与建新之间。</strong>
           序号 ${r.current} 的旧实例已拆除、卷已解绑。此时可以“继续重建”，
           也可以直接回滚，序号 ${r.current} 不会被未经确认的新 Pod 接管。</div>`
      : "";

    let actions = "";
    if (r.phase === "paused") {
      actions += `<button class="btn primary" style="width:auto" data-action="continue">继续重建序号 ${r.current}</button>`;
      actions += `<button class="btn" data-action="pause" data-enabled="0">取消后续暂停</button>`;
    } else if (r.phase === "in_progress") {
      actions += `<button class="btn" data-action="pause" data-enabled="${r.pause_between ? "0" : "1"}">
        ${r.pause_between ? "关闭拆建暂停" : "开启拆建暂停"}</button>`;
    }

    body.innerHTML = `
      <p class="small">
        ${esc(r.from_image)} → <code>${esc(r.target_image)}</code>
        <span class="tiny muted"> · 发起于 ${esc(r.started_at.replace("T", " ").slice(0, 19))}</span>
      </p>
      <div class="rollout-steps">${steps}</div>
      ${banner}
      <div class="actions-row">${actions}</div>`;
    syncButtons();
  }

  function renderPods() {
    const rows = $("#pod-rows");
    if (!rows || !state.current) return;
    const r = activeRollout();
    rows.innerHTML = state.current.pods.map((row) => {
      const p = row.pod;
      const v = row.volume;
      const readyBadge = p
        ? `<span class="dot ${p.ready ? "ready" : "pending"}"></span>${p.ready ? "就绪" : "未就绪"}`
        : `<span class="dot gone"></span> 已拆除`;
      const owner = v.owner
        ? `<code>${esc(row.claim_owner_pod || v.owner)}</code>`
        : `<span class="muted">未挂载</span>`;
      const readyBtn = p && p.can_report_ready
        ? `<button class="btn small" data-action="ready" data-ordinal="${row.ordinal}"
             data-uid="${esc(p.uid)}" data-rollout="${r ? r.id : ""}">上报就绪</button>`
        : `<span class="muted tiny">—</span>`;
      return `
        <tr class="ordinal-row">
          <td class="ordinal">${row.ordinal}</td>
          <td>
            ${p ? `<code class="uid">${esc(p.short_uid)}</code><div class="tiny muted">${esc(p.name)}</div>` : `<span class="muted">无运行实例</span>`}
          </td>
          <td>${p ? `<code>${esc(p.image)}</code><div class="tiny muted">${esc(p.revision)}</div>` : "—"}</td>
          <td>${readyBadge}</td>
          <td><code>${esc(v.claim)}</code><div class="tiny muted">gen ${v.generation}</div></td>
          <td>${owner}</td>
          <td class="data-cell"><details><summary>${esc(v.data.tenant || "—")}${v.data.checksum ? " · " + esc(String(v.data.checksum).slice(0, 14)) + "…" : ""}</summary><pre>${esc(JSON.stringify(v.data, null, 2))}</pre></details></td>
          <td>${readyBtn}</td>
        </tr>`;
    }).join("");
    syncButtons();
  }

  function renderLists() {
    const retired = $("#retired-list");
    if (retired) {
      retired.innerHTML = state.current.retired.length
        ? state.current.retired.map((p) => `
            <li>
              <div><code>${esc(p.name)}</code> <span class="tiny muted">${esc(p.short_uid)}</span></div>
              <div class="tiny">${esc(p.image)} · ${p.was_ready ? "曾就绪" : "未就绪"} · ${esc(p.reason)}</div>
            </li>`).join("")
        : `<li class="muted small">暂无被拆除的实例</li>`;
    }
    const log = $("#event-log");
    if (log) {
      log.innerHTML = state.current.events.map((e) => `
        <li class="log-${esc(e.level)}">
          <time>${esc((e.at || "").slice(11, 19))}</time>
          <span>${esc(e.message)}</span>
        </li>`).join("");
    }
    const history = $("#history-list");
    if (history) {
      history.innerHTML = state.current.history.length
        ? state.current.history.map((h) => `
            <li>
              <div>
                <span class="pill tiny-pill">${h.kind === "upgrade" ? "升级" : "回滚"} #${h.id}</span>
                <span class="pill tiny-pill ${h.result === "completed" ? "ok" : "bad"}">${esc(h.result)}</span>
              </div>
              <div class="small">${esc(h.from_image)} → ${esc(h.target_image)}</div>
            </li>`).join("")
        : `<li class="muted small">还没有已完成的升级或回滚</li>`;
    }
    const inv = $(".top-actions .pill");
    if (inv) {
      inv.className = `pill ${state.current.invariants.ok ? "ok" : "bad"}`;
      inv.textContent = `卷独占校验 ${state.current.invariants.ok ? "通过" : "异常"}`;
    }
  }

  function render(next) {
    state.current = next;
    renderRollout();
    renderPods();
    renderLists();
    syncButtons();
  }

  document.addEventListener("click", (ev) => {
    const btn = ev.target.closest("button[data-action]");
    if (!btn) return;
    const role = btn.dataset.action;
    if (role === "reset") {
      if (!window.confirm("重置会清空卷数据并恢复三个基线实例，确定吗？")) return;
      action("reset");
    } else if (role === "rollback") {
      const r = activeRollout();
      action("rollback", { rollout_id: r ? r.id : null });
    } else if (role === "continue") {
      const r = activeRollout();
      action("continue", { rollout_id: r ? r.id : null });
    } else if (role === "pause") {
      const r = activeRollout();
      action("pause", { enabled: btn.dataset.enabled === "1", rollout_id: r ? r.id : null });
    } else if (role === "ready") {
      const ordinal = Number(btn.dataset.ordinal);
      const uid = btn.dataset.uid;
      const rid = btn.dataset.rollout ? Number(btn.dataset.rollout) : null;
      fetch(`/api/pods/${ordinal}/ready`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ uid, rollout_id: rid }),
      }).then(async (res) => {
        const body = await res.json().catch(() => ({}));
        if (body.state) render(body.state);
        if (!res.ok || !body.ok) notify("err", body.error || "上报失败");
        else notify("ok", `序号 ${ordinal} 已就绪`);
        syncButtons();
      });
    }
  });

  $("#upgrade-form")?.addEventListener("submit", (ev) => {
    ev.preventDefault();
    const image = $("#image").value.trim();
    const pause = $("#pause-between").checked;
    if (!image) return;
    action("upgrade", { image, pause_between: pause }).then((s) => {
      if (s) notify("ok", `升级已发起，等待序号 ${s.rollout.current} 就绪`);
    });
  });

  // Poll so the page stays accurate if another operator (or a scripted POD)
  // reports readiness concurrently.
  window.setInterval(async () => {
    if (state.busy) return;
    try {
      const res = await fetch("/api/state", { cache: "no-store" });
      if (!res.ok) return;
      const body = await res.json();
      const prev = state.current;
      render(body);
      if (prev && JSON.stringify(prev) !== JSON.stringify(body)) syncButtons();
    } catch (_) { /* offline; keep last state */ }
  }, 4000);

  render(window.__INITIAL_STATE__);
})();
