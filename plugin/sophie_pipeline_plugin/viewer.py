"""The viewer's Pipeline tab (`sophie_code.viewer_tabs` entry point): the pipeline's jobs, their state, scheduled
runs and logs. Read-only: runs go through SOPHIE (pipeline_run), who asks first."""

from __future__ import annotations

from sophie_pipeline_plugin import jobs


def api(route: str, qs: dict, home, store) -> tuple[int, object]:
    root = jobs.checkout()
    if root is None:
        return 404, {"error": "no pipeline checkout (set SOPHIE_PIPELINE_DIR)"}
    if route == "/api/pipeline":
        try:
            return 200, {"root": str(root), "jobs": [jobs.state(root, j) for j in jobs.load(root).values()]}
        except jobs.JobError as exc:
            return 500, {"error": str(exc)}
    if route == "/api/pipeline/log":
        name = (qs.get("job") or [""])[0]
        if not jobs.NAME_RE.match(name):
            return 400, {"error": "bad job name"}
        try:
            return 200, {"job": name, "log": jobs.log_tail(root, jobs.get(root, name), 200)}
        except jobs.JobError as exc:
            return 404, {"error": str(exc)}
    return 404, {"error": "unknown pipeline route"}


BODY = r"""<div class="layout">
  <aside>
    <div class="label">Jobs</div>
    <div id="list" class="muted">Loading…</div>
    <div class="muted" style="font-size:12px;margin-top:10px">Read-only. Ask SOPHIE to dry-run or run a job; she asks you first.</div>
  </aside>
  <main id="detail"><div class="card muted">Loading…</div></main>
</div>
<script>
__COMMON_JS__
let DATA = null;
function flag(j) {
  if (j.running) return `<span class="pill warn">running</span>`;
  const st = j.status || {}, res = String((j.task || {}).last_result ?? "");
  if (st.ok === false || (res && res !== "0")) return `<span class="pill warn">attention</span>`;
  if (st.ok) return `<span class="pill info">ok</span>`;
  return "";
}
function drawList() {
  const el = document.getElementById("list");
  el.innerHTML = DATA.jobs.map(j => `<button class="item" data-job="${esc(j.job)}"><span class="t">${esc(j.job)} ${flag(j)}</span>` +
    `<span class="m">${esc(j.writes)} · ${esc((j.task || {}).last_run || (j.last_sophie_run || {}).ended || "no runs seen")}</span></button>`).join("");
  el.querySelectorAll(".item").forEach(b => b.onclick = () => show(b.dataset.job));
}
function overview() {
  const rows = DATA.jobs.map(j => `<tr><td><a href="#" class="link pick" data-job="${esc(j.job)}">${esc(j.job)}</a> ${flag(j)}</td>` +
    `<td>${esc(j.writes)}</td><td>${esc((j.status || {}).summary || "")}</td><td>${esc((j.task || {}).last_run || "")} ${esc((j.task || {}).last_result ? "(" + j.task.last_result + ")" : "")}</td>` +
    `<td>${esc((j.task || {}).next_run || "")}</td></tr>`).join("");
  document.getElementById("detail").innerHTML = `<div class="card"><div class="head"><strong style="font-size:17px">Data pipeline</strong>` +
    `<span class="muted">${esc(DATA.root)}</span></div><div class="table-wrap"><table><thead><tr><th>job</th><th>writes</th><th>status</th>` +
    `<th>last scheduled run (result)</th><th>next</th></tr></thead><tbody>${rows}</tbody></table></div></div>`;
  document.querySelectorAll("#detail .pick").forEach(a => a.onclick = e => { e.preventDefault(); show(a.dataset.job); });
}
async function show(name) {
  document.querySelectorAll("#list .item").forEach(b => b.classList.toggle("active", b.dataset.job === name));
  history.replaceState(null, "", "/pipeline?job=" + encodeURIComponent(name));
  const j = DATA.jobs.find(x => x.job === name), r = await fetch(`/api/pipeline/log?job=${encodeURIComponent(name)}`).then(x => x.json());
  const t = j.task || {}, s = j.status || {}, run = j.last_sophie_run;
  document.getElementById("detail").innerHTML = `<div class="card"><div class="head"><strong style="font-size:16px">${esc(j.job)}</strong> ${flag(j)}` +
    `<span class="end muted">${esc(j.writes)}${j.dry_run ? " · has a dry run" : ""}${j.takes ? " · ~" + esc(j.takes) : ""}</span></div>` +
    `<div style="margin-top:6px">${esc(j.about)}</div><div class="muted" style="margin-top:6px"><strong>Overwrites:</strong> ${esc(j.overwrites)}</div>` +
    (j.status ? `<div style="margin-top:8px"><strong>Status:</strong> ${s.ok ? "OK" : s.ok === false ? "NEEDS ATTENTION" : "unknown"} ${esc(s.summary)} <span class="muted">${esc(s.when || "")}</span></div>` : "") +
    (j.task ? `<div><strong>Scheduled task</strong> <code>${esc(t.task)}</code>: ${esc(t.state || "")}, last run ${esc(t.last_run || "?")} (result ${esc(t.last_result || "?")}), next ${esc(t.next_run || "?")}</div>` : "") +
    (run ? `<div><strong>SOPHIE's last run:</strong> ended ${esc(run.ended)}, exit ${esc(run.exit)}</div>` : "") +
    (j.running ? `<div><strong>Running:</strong> ${esc(j.running)}</div>` : "") + `</div>` +
    `<div class="card" style="margin-top:12px"><div class="label">Log</div><pre style="white-space:pre-wrap;font-size:12px;max-height:520px;overflow:auto">${esc(r.log || r.error || "no log yet")}</pre></div>`;
}
async function init() {
  DATA = await fetch("/api/pipeline").then(r => r.json());
  if (DATA.error) { document.getElementById("detail").innerHTML = `<div class="card err">${esc(DATA.error)}</div>`; document.getElementById("list").textContent = ""; return; }
  drawList();
  const want = new URLSearchParams(location.search).get("job");
  if (want && DATA.jobs.find(j => j.job === want)) show(want); else overview();
}
init();
</script>
"""


def tab():
    from sophie_code.extensions.viewer import ViewerTab

    return ViewerTab(name="Pipeline", path="/pipeline", body=lambda: BODY, api_prefix="/api/pipeline", api=api,
                     shared_header=True)
