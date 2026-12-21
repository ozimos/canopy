const $ = id => document.getElementById(id)
const engines = {pg:'PostgreSQL',bounded:'Rama · bounded',broad:'Rama · broad'}
const financeReaders={'pg-live':'PostgreSQL runtime','pg-view':'PostgreSQL projection','rama-live':'Rama runtime','rama-view':'Rama projection'}
Object.assign(engines,financeReaders)
let financial=false
const usd=n=>'$'+n.toLocaleString('en-US')
const palette = [['#d6eeff','#4a99d1'],['#f5deff','#b680cf'],['#ffead2','#e0a155'],['#d5efe8','#42a389']]
const benchmark = () => location.hash === '#bench'
let people, root, timer, request = 0
async function api(path,options) {
  const r = await fetch(path,options)
  if(!r.ok) throw Error(await r.text())
  return r.json()
}
const viewerPath = () => $('viewer').value ? '/'+$('viewer').value : ''
function details(row){
  if(!row.track) return ''
  return '<small>'+row.team+' · '+row.track+row.grade+(row.salary!=null?' · $'+row.salary.toLocaleString('en-US'):'')+'</small>'
}
function card(p){
  const initials = p.name.split(' ').map(s=>s[0]).join('')
  return `<button class="card" data-id="${p.id}" title="Focus on ${p.name}">
    <span class="avatar">${initials}</span><span><b>${p.name}</b><small>${p.title}</small>${details(p)}
    ${p.summary?`<small>Team · ${p.summary.employees} staff · ${p.summary.open} open<br>${usd(p.summary.cost)} visible</small>`:''}</span>
    <span class="num">${p.children.length} ↓</span></button>
    ${p.roles.filter(r=>r.track).map(r=>`<div class="opening">Open · ${r.request_id}${details(r)}</div>`).join('')}`
}
function draw(){
  let p = people.get(root)
  const reports = p=>p.children.map(id=>people.get(id)).filter(Boolean)
  const child = p => card(p)+(reports(p).length ? '<div class="reports">'+reports(p).map(child).join('')+'</div>' : '')
  const branches = reports(p).map((item,i)=>`<div class="branch" style="--tint:${palette[i][0]};--line:${palette[i][1]}">${child(item)}</div>`).join('')
  $('canvas').innerHTML = `<div class="tree"><div class="root">${card(p)}</div>${branches ? '<div class="branches">'+branches+'</div>' : ''}</div>`
  $('detail').textContent = p.name+' · '+p.team+' · '+p.children.length+' reports · '+p.roles.length+' open roles · '+p.id
  if(p.summary){
    const s=p.summary
    $('summary').innerHTML=`<h2>Full subtree · ${p.name}</h2>
    <p>${s.employees} employees · ${s.open} openings · Payroll ${usd(s.payroll)} · Budget ${usd(s.budget)} · Visible cost ${usd(s.cost)}</p>
    <details><summary>Visible totals by track and level</summary>
    <table><thead><tr><th>Grade</th><th>Employees</th><th>Open</th><th>Payroll</th><th>Budget</th></tr></thead>
    <tbody>${s.breakdown.map(r=>`<tr><td>${r.track}${r.grade}</td><td>${r.employees}</td><td>${r.open}</td><td>${usd(r.payroll)}</td><td>${usd(r.budget)}</td></tr>`).join('')}</tbody></table></details>`
  }
  $('reset').hidden = !p.level
}
$('canvas').onclick = e => {
  const button=e.target.closest('[data-id]')
  if(button){root=button.dataset.id;draw()}
}
$('reset').onclick = ()=>{root=people.keys().next().value;draw()}
async function load(){
  const id=++request
  $('note').textContent='Reading chart…'
  people=null
  $('canvas').replaceChildren()
  $('summary').replaceChildren()
  $('detail').textContent=''
  $('reset').hidden=true
  const data=await api('/chart/'+$('engine').value+'/'+$('depth').value+viewerPath())
  if(id!==request || benchmark()) return
  people=new Map(data.people.map(p=>[p.id,p]))
  root=data.people[0].id
  $('note').textContent=people.size+' people loaded · '+data.ms.toFixed(2)+' ms server read · Select a person to focus'
  draw()
}
function table(rows){
  const max=Math.max(...rows.map(r=>r.p50))
  return `<table><thead><tr><th>Engine</th><th>p50 ms</th><th>p95 ms</th><th>p99 ms</th><th>Max ms</th><th>Reads/s</th><th>Errors</th></tr></thead>
    <tbody>${rows.map(r=>`<tr><td>${engines[r.engine]}<i class="bar" style="background:${({pg:'#1a806d',bounded:'#438bc7',broad:'#ab79ca','pg-live':'#0b8066','pg-view':'#0b5252','rama-live':'#3567bd','rama-view':'#67459c'})[r.engine]};width:${100*r.p50/max}%"></i></td>
    ${['p50','p95','p99','max','ops'].map(k=>'<td>'+(r[k]?.toFixed(2)??'—')+'</td>').join('')}<td>${r.errors}</td></tr>`).join('')}</tbody></table>`
}
async function results(run=false){
  clearTimeout(timer)
  const r=await (run ? api('/run/'+$('depth').value+viewerPath(),{method:'POST',headers:{'X-Chart-Lab':'1'}}) : api('/results'))
  if(!benchmark()) return
  $('results').replaceChildren()
  $('action').disabled=$('depth').disabled=r.status==='running'
  if(r.status==='running'){
    $('note').textContent='Checking parity and timing all three readers…'
    timer=setTimeout(()=>results().catch(fail),750)
    return
  }
  if(r.status==='failed') throw Error(r.message)
  $('note').textContent='Serial and four-client reads · Same fixture · Warmup excluded'
  if(r.status==='complete'){
    $('results').innerHTML=`<section class="panel"><div class="row"><b>Depth ${r.depth} · ${r.people} people · ${r.roles} open roles · Parity passed</b>
    <a class="download" download="chart-results.json" href="/results">Download JSON ↓</a></div>
    <p>${r.mode} · ${new Date(r.date).toLocaleString()} · Bars show median latency</p>
    ${[1,4].map(n=>'<h2>'+(n===1?'Serial · 50 reads':'Four clients · 40 reads')+'</h2>'+table(r.results.filter(row=>row.clients===n))).join('')}</section>`
  }
  if(financial){
    $('results').insertAdjacentHTML('beforeend','<div class="panel">All four readers include the full reporting subtree for each displayed person. Runtime reads group facts on demand. Projected reads use incrementally maintained totals. Both apply the selected viewer’s grants before returning results.</div>')
    return
  }
  $('results').insertAdjacentHTML('beforeend','<div class="panel"><h2>What this measures</h2><p>PostgreSQL filters a reporting closure by depth. Rama bounded reads only the requested levels. Rama broad reads every level before filtering. Each returns the same people, report IDs and open roles. Times include backend access and chart assembly. Browser rendering and HTTP are excluded.</p><p>Start a run on a quiet host. The latest result stays available until the server stops.</p></div>')
}
function fail(e){$('error').textContent=e.message;$('note').textContent='';$('action').disabled=$('depth').disabled=false}
function route(){
  clearTimeout(timer)
  const b=benchmark()
  $('error').textContent=''
  $('title').textContent=b?'Read benchmarks':'Organization chart'
  $('action').textContent=b?'Run benchmark':'Refresh'
  $('engine').hidden=$('chart').hidden=b
  $('results').hidden=!b
  $('action').disabled=$('depth').disabled=false
  $('benchTab').classList.toggle('active',b)
  $('chartTab').classList.toggle('active',!b)
  ;(b?results():load()).catch(fail)
}
$('action').onclick=()=>{ $('error').textContent='';(benchmark()?results(true):load()).catch(fail) }
$('viewer').onchange=$('engine').onchange=$('depth').onchange=route
Promise.all([api('/users'),api('/finance')]).then(([users,enabled])=>{
  financial=enabled
  if(enabled){
    $('engine').replaceChildren()
    for(const [id,label] of Object.entries(financeReaders)) $('engine').add(new Option(label,id))
  }
  for(const u of users) $('viewer').add(new Option(u.name,u.id))
  $('viewer').hidden=!users.length
  window.onhashchange=route
  route()
}).catch(fail)
