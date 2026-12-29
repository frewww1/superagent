"""内置的工单可视化看板（纯静态 HTML + 原生 fetch，无外部依赖）。"""

TICKET_UI_HTML = r"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Superagent 工单看板</title>
<style>
  :root{--bg:#0f172a;--panel:#111c33;--panel2:#16233d;--line:#243453;--fg:#e6edf7;--muted:#8ea1c0;--accent:#4da3ff;--ok:#34c38f;--warn:#f0b849;--bad:#ef6b6b;--chip:#1d2c48;}
  *{box-sizing:border-box} body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI","Microsoft YaHei",sans-serif}
  header{padding:14px 20px;border-bottom:1px solid var(--line);display:flex;align-items:center;gap:14px;flex-wrap:wrap;background:var(--panel)}
  h1{font-size:17px;margin:0;font-weight:600} .muted{color:var(--muted)} .grow{flex:1}
  button,input,select{background:var(--panel2);color:var(--fg);border:1px solid var(--line);border-radius:6px;padding:6px 10px;font:inherit}
  button{cursor:pointer} button:hover{border-color:var(--accent)} button.active{background:#1e3a5f;border-color:var(--accent)}
  main{padding:16px 20px;display:grid;grid-template-columns:minmax(0,1fr);gap:16px}
  section{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:12px 14px}
  h2{font-size:14px;margin:0 0 10px;font-weight:600;display:flex;align-items:center;gap:8px}
  table{width:100%;border-collapse:collapse} th,td{padding:7px 8px;border-bottom:1px solid var(--line);text-align:left;vertical-align:top}
  th{color:var(--muted);font-weight:500;font-size:12px;white-space:nowrap} tr.ticket-row{cursor:pointer} tr.ticket-row:hover{background:#15243f}
  .badge{display:inline-block;padding:1px 8px;border-radius:999px;font-size:12px;background:var(--chip);border:1px solid var(--line);white-space:nowrap}
  .st-waiting_human,.st-failed,.st-dead{color:#ffd9d9;border-color:#7a3a3a;background:#3a1f25}
  .st-working,.st-running{color:#d7ecff;border-color:#2d5b8c;background:#18304d}
  .st-ready,.st-open{color:#fff1cf;border-color:#7a5a26;background:#3b2f1b}
  .st-done,.st-sent,.st-completed,.st-cancelled,.st-idle{color:#d8ffe9;border-color:#27634a;background:#18382b}
  .grid2{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:12px}
  .card{background:var(--panel2);border:1px solid var(--line);border-radius:8px;padding:10px 12px;cursor:pointer}
  .card:hover{border-color:var(--accent)} .card b{display:block;margin-bottom:4px}
  .small{font-size:12px;color:var(--muted)} .ellipsis{max-width:420px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
  #drawer{position:fixed;top:0;right:0;width:min(720px,96vw);height:100%;background:var(--panel);border-left:1px solid var(--line);box-shadow:-8px 0 30px rgba(0,0,0,.35);transform:translateX(105%);transition:transform .18s ease;overflow:auto;z-index:20;padding:14px 16px}
  #drawer.open{transform:translateX(0)} #drawer h2{position:sticky;top:-14px;background:var(--panel);padding:8px 0;z-index:1}
  pre{background:#0b1324;border:1px solid var(--line);border-radius:6px;padding:8px;overflow:auto;font-size:12px;line-height:1.45}
  .kv{display:grid;grid-template-columns:110px minmax(0,1fr);gap:4px 8px;margin:6px 0}
  .kv dt{color:var(--muted)} .kv dd{margin:0;word-break:break-word}
  .pill{display:inline-block;padding:2px 7px;border-radius:5px;background:var(--chip);margin:0 4px 4px 0;font-size:12px}
  .stack{border:1px solid var(--line);border-radius:7px;padding:8px;margin:6px 0;background:#0f1a2f}
  .toolbar{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:8px}
</style>
</head>
<body>
<header>
  <a href="/ui/superagent" style="color:var(--accent)">← 业务看板</a>
  <a href="/ui/relay" style="color:var(--accent)">调度看板</a>
  <h1>Superagent 工单看板</h1>
  <span id="summary" class="muted"></span>
  <span class="grow"></span>
  <input id="search" placeholder="搜索标题 / ticket_id / 内容" style="width:240px"/>
  <button id="btnRefresh">立即刷新</button>
  <span id="stamp" class="small"></span>
</header>
<main>
  <section>
    <h2>需要处理 <span id="pendingCount" class="badge"></span></h2>
    <div id="pendingBox" class="grid2"></div>
  </section>
  <section>
    <h2>工单 <span id="ticketCount" class="badge"></span></h2>
    <div class="toolbar" id="statusFilter"></div>
    <div style="overflow:auto">
      <table>
        <thead><tr><th>ID</th><th>标题</th><th>状态</th><th>策略</th><th>Worker</th><th>外发</th><th>摘要</th><th>更新时间</th></tr></thead>
        <tbody id="ticketRows"></tbody>
      </table>
    </div>
  </section>
  <section>
    <h2>持久化话题 <span id="topicCount" class="badge"></span></h2>
    <div style="overflow:auto">
      <table>
        <thead><tr><th>topic_id</th><th>标题</th><th>群/会话</th><th>状态</th><th>触发</th><th>关联工单</th><th>最后活跃</th></tr></thead>
        <tbody id="topicRows"></tbody>
      </table>
    </div>
  </section>
</main>
<aside id="drawer">
  <div style="display:flex;align-items:center;gap:8px">
    <h2 id="drawerTitle" style="flex:1">工单详情</h2>
    <button id="drawerClose">关闭</button>
  </div>
  <div id="drawerBody" class="muted">点击工单查看详情</div>
</aside>
<script>
const STATUS_ORDER = ['waiting_human','working','failed','ready','open','idle','done','cancelled'];
const state = { tickets: [], pending: {tickets:[],workers:[],failed_workers:[],count:0}, topics: [], filter: 'all', q: '', selected: null };

function esc(s){ return String(s == null ? '' : s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
function badge(v){ return `<span class="badge st-${esc(v)}">${esc(v || '-')}</span>`; }
function short(s, n=90){ s = String(s == null ? '' : s); return s.length > n ? s.slice(0,n) + '…' : s; }
function fmtTime(s){ if(!s) return '-'; const d = new Date(s); if (isNaN(d)) return String(s); return d.toLocaleString(); }
function outboundSummary(t){
  const arr = Array.isArray(t.outbound) ? t.outbound : [];
  if (!arr.length) return '-';
  const pending = arr.filter(a => a.status === 'pending' || a.status === 'sending').length;
  const dead = arr.filter(a => a.status === 'dead').length;
  const parts = [];
  if (pending) parts.push(`待发${pending}`);
  if (dead) parts.push(`失败${dead}`);
  if (!parts.length) parts.push(`已发${arr.filter(a=>a.status==='sent').length}`);
  return parts.join(' / ');
}
function ticketMatches(t){
  if (state.filter !== 'all' && t.status !== state.filter) return false;
  if (!state.q) return true;
  const q = state.q.toLowerCase();
  return [t.ticket_id,t.title,t.summary,t.requester,t.open_question,(t.outbound||[]).map(a=>a.text||a.markdown||'').join(' ')].join(' ').toLowerCase().includes(q);
}

function renderPending(){
  const p = state.pending;
  document.getElementById('pendingCount').textContent = p.count || 0;
  const cards = [];
  (p.tickets||[]).forEach(t => cards.push(`
    <div class="card" data-ticket="${esc(t.ticket_id)}">
      <b>⚠ ${esc(t.title || t.ticket_id)}</b>
      <div class="small">${esc(t.ticket_id)} · ${badge('waiting_human')} · ${esc(t.requester||'-')}</div>
      <div style="margin-top:5px">${esc(short(t.open_question || '等待确认', 160))}</div>
      <div class="small" style="margin-top:4px">待发/待处理输入 ${esc(t.pending_inputs||0)} · 更新 ${esc(fmtTime(t.updated_at))}</div>
    </div>`));
  (p.workers||[]).forEach(w => cards.push(`
    <div class="card" data-ticket="${esc(w.ticket_id||'')}">
      <b>🛂 待审批 worker ${esc(w.worker_id)}</b>
      <div class="small">${esc(w.title || '-')} · ${esc(w.ticket_id||'无工单')}</div>
      <div style="margin-top:5px">${esc(short(JSON.stringify(w.pending_interactions||[]),160))}</div>
    </div>`));
  document.getElementById('pendingBox').innerHTML = cards.length ? cards.join('') : '<div class="muted">当前没有需要你处理的事项</div>';
}

function renderFilters(){
  const counts = {};
  state.tickets.forEach(t => counts[t.status] = (counts[t.status]||0)+1);
  const statuses = ['all', ...STATUS_ORDER.filter(s => counts[s])];
  document.getElementById('statusFilter').innerHTML = statuses.map(s => {
    const label = s === 'all' ? `全部 (${state.tickets.length})` : `${s} (${counts[s]||0})`;
    return `<button class="${state.filter===s?'active':''}" data-status="${esc(s)}">${esc(label)}</button>`;
  }).join('');
}
function setFilter(s){ state.filter = s; render(); }

function renderTickets(){
  const list = state.tickets.filter(ticketMatches);
  document.getElementById('ticketCount').textContent = `${list.length} / ${state.tickets.length}`;
  document.getElementById('ticketRows').innerHTML = list.map(t => {
    const workers = (t.workers||[]).length;
    const out = outboundSummary(t);
    return `<tr class="ticket-row" data-ticket="${esc(t.ticket_id)}">
      <td><code>${esc(t.ticket_id)}</code></td>
      <td>${esc(t.title || '-')}</td>
      <td>${badge(t.status)}</td>
      <td>${esc(t.dispatch_policy || '-')}${t.workflow ? ' / ' + esc(t.workflow) : ''}</td>
      <td>push ${esc(t.runner_pushes||0)} · worker ${esc(workers)}</td>
      <td>${esc(out)}</td>
      <td class="ellipsis">${esc(short(t.summary || t.open_question || '', 80))}</td>
      <td class="small">${esc(fmtTime(t.updated_at))}</td>
    </tr>`;
  }).join('') || '<tr><td colspan="8" class="muted">没有匹配的工单</td></tr>';
}

function renderTopics(){
  document.getElementById('topicCount').textContent = state.topics.length;
  document.getElementById('topicRows').innerHTML = state.topics.map(t => `
    <tr>
      <td><code>${esc(t.topic_id)}</code></td>
      <td>${esc(t.title || '-')}</td>
      <td>${esc(t.chat_name || t.chat_id || '-')}</td>
      <td>${badge(t.status)}</td>
      <td>${esc(t.trigger || '-')}</td>
      <td>${t.ticket_id ? `<a href="/ui/tickets?ticket=${encodeURIComponent(t.ticket_id)}" data-ticket="${esc(t.ticket_id)}" style="color:var(--accent)">${esc(t.ticket_id)}</a>` : '-'}</td>
      <td class="small">${esc(fmtTime(t.last_active_at))}</td>
    </tr>`).join('') || '<tr><td colspan="7" class="muted">暂无话题</td></tr>';
}
function render(){
  document.getElementById('pendingCount').textContent = state.pending.count || 0;
  renderPending(); renderFilters(); renderTickets(); renderTopics();
  const p = state.pending;
  document.getElementById('summary').textContent = `待处理 ${p.count||0} · 工单 ${state.tickets.length} · 话题 ${state.topics.length}`;
}

async function load(){
  try {
    const [tr, pr, tp] = await Promise.all([
      fetch('/api/tickets?include_closed=1&limit=500').then(r=>r.json()),
      fetch('/api/pending_actions').then(r=>r.json()),
      fetch('/api/topics?limit=500').then(r=>r.json())
    ]);
    state.tickets = tr.tickets || [];
    state.pending = { tickets: pr.tickets||[], workers: pr.workers||[], failed_workers: pr.failed_workers||[], count: pr.count||0 };
    state.topics = tp.topics || [];
    render();
    document.getElementById('stamp').textContent = '更新于 ' + new Date().toLocaleTimeString();
  } catch (e) {
    document.getElementById('stamp').textContent = '加载失败: ' + e;
  }
}

async function openTicket(id){
  if (!id) return;
  const drawer = document.getElementById('drawer');
  drawer.classList.add('open');
  document.getElementById('drawerTitle').textContent = '工单 ' + id;
  document.getElementById('drawerBody').innerHTML = '<span class="muted">加载中…</span>';
  try {
    const r = await fetch('/api/tickets/' + encodeURIComponent(id)).then(x=>x.json());
    if (!r.ok) throw new Error(r.error || 'not found');
    const t = r.ticket || {};
    const workers = (t.workers||[]).map(w => `<div class="stack"><span class="pill">${esc(w.worker_id)}</span> ${badge(w.status)} ${esc(w.title||'')}<div class="small">conversation: ${esc(w.conversation_id||'-')} · created ${esc(fmtTime(w.created_at))}</div></div>`).join('') || '<div class="muted">无 worker</div>';
    const dels = (t.deliverables||[]).map(d => `<div class="stack">${esc(d.type||'-')}${d.worker_id?' · '+esc(d.worker_id):''}<div class="small">${esc(short(d.summary||d.text||d.url||'', 300))}</div></div>`).join('') || '<div class="muted">无交付物</div>';
    const outs = (t.outbound||[]).map(a => `<div class="stack"><span class="pill">${esc(a.kind)}</span> ${badge(a.status)} attempt ${esc(a.attempts||0)}
      <div class="small">目标: ${esc(a.target && a.target.chat_name || a.target && a.target.chat_id || a.target && a.target.open_chat_id || a.target && a.target.user_id || '-')} · idem: ${esc(a.idempotency_key||'-')}</div>
      <div>${esc(short(a.text || a.markdown || '', 400))}</div>
      ${a.last_error ? `<div class="small" style="color:var(--bad)">error: ${esc(a.last_error)}</div>` : ''}
      ${a.provider_message_id ? `<div class="small">provider_msg: ${esc(a.provider_message_id)} ${esc(a.sent_at||'')}</div>` : ''}</div>`).join('') || '<div class="muted">无外发动作</div>';
    const inputs = (t.inputs||[]).map(i => `<div class="stack"><span class="pill">${esc(i.status||'')}</span> ${esc(i.sender||'-')} <span class="small">${esc(fmtTime(i.created_at))}</span><div>${esc(short(i.text||'', 400))}</div></div>`).join('') || '<div class="muted">无输入</div>';
    const hist = (t.history||[]).slice().reverse().map(h => `<div class="stack"><span class="pill">${esc(h.kind||'')}</span> <span class="small">${esc(fmtTime(h.created_at))}</span><div>${esc(short(h.content||'', 400))}</div></div>`).join('') || '<div class="muted">无历史</div>';
    const rt = t.reply_target && Object.keys(t.reply_target).length ? `<pre>${esc(JSON.stringify(t.reply_target,null,2))}</pre>` : '<span class="muted">未记录</span>';
    document.getElementById('drawerBody').innerHTML = `
      <div style="margin-bottom:8px">${badge(t.status)} ${esc(t.title||'')}</div>
      <dl class="kv">
        <dt>ticket_id</dt><dd><code>${esc(t.ticket_id)}</code></dd>
        <dt>策略/workflow</dt><dd>${esc(t.dispatch_policy||'-')} / ${esc(t.workflow||'-')}</dd>
        <dt>来源/requester</dt><dd>${esc(t.source||'-')} / ${esc(t.requester||'-')}</dd>
        
        <dt>open_question</dt><dd>${esc(t.open_question||'-')}</dd>
        <dt>summary</dt><dd>${esc(t.summary||'-')}</dd>
        <dt>reply_target</dt><dd>${rt}</dd>
        <dt>created/updated</dt><dd>${esc(fmtTime(t.created_at))} / ${esc(fmtTime(t.updated_at))}</dd>
      </dl>
      <h3>Worker</h3>${workers}
      <h3>交付物</h3>${dels}
      <h3>外发动作（outbound）</h3>${outs}
      <h3>输入（inputs）</h3>${inputs}
      <h3>历史</h3>${hist}
      <details style="margin-top:10px"><summary>原始 JSON</summary><pre>${esc(JSON.stringify(t,null,2))}</pre></details>`;
  } catch(e) {
    document.getElementById('drawerBody').innerHTML = '<span style="color:var(--bad)">加载失败: '+esc(e)+'</span>';
  }
}
document.addEventListener('click',e=>{
  const target=e.target.closest('[data-ticket],[data-status]');
  if(!target) return;
  e.preventDefault();
  if(target.hasAttribute('data-ticket')) openTicket(target.dataset.ticket);
  else setFilter(target.dataset.status);
});
document.getElementById('drawerClose').onclick = () => document.getElementById('drawer').classList.remove('open');
document.getElementById('search').oninput = (e) => { state.q = e.target.value.trim(); renderTickets(); };
document.getElementById('btnRefresh').onclick = load;
load();
const directTicket = new URLSearchParams(location.search).get('ticket');
if(directTicket) openTicket(directTicket);
setInterval(load, 4000);
</script>
</body>
</html>"""
