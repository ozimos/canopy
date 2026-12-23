const $ = id => document.getElementById(id)
const engines = {pg:'PostgreSQL',bounded:'Rama bounded',broad:'Rama broad'}
Object.assign(engines,{'pg-tx':'PG transaction','pg-worker':'PG worker','pg-early':'PG early','pg-live':'PG runtime','pg-view':'PG projection','rama-live':'Rama runtime','rama-view':'Rama projection'})
const colors = {pg:'#0b8066',bounded:'#3567bd',broad:'#8b56ae'}
Object.assign(colors,{'pg-tx':'#0b8066','pg-worker':'#3567bd','pg-early':'#ae6120','pg-live':'#0b8066','pg-view':'#0b5252','rama-live':'#3567bd','rama-view':'#67459c'})
const repo = 'https://github.com/ozimos/canopy'
const fmt = n => n.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2})
let clients = 1, run, chart, focusId

async function get(path){
  const response = await fetch(path)
  if (!response.ok) throw Error('Unable to load '+path)
  return response.json()
}
function render(){
  if(!run) return
  $('workload').textContent=(run.workload==='finance'?'Subtree financials · Engineering HR':run.viewer?'Runtime ABAC · Engineering HR':'Unrestricted baseline')+' · '+run.people+' people · '+run.roles+' visible openings · PostgreSQL and a real Rama cluster'
  const rows = run.results.filter(r=>r.clients===clients)
  const metric = $('metric').value
  const effect=$('effect')
  effect.hidden=run.workload!=='finance'
  effect.replaceChildren()
  if(!effect.hidden){
    const latency=engine=>rows.find(r=>r.engine===engine)[metric]
    for(const [key,label] of [['pg','PostgreSQL'],['rama','Rama']]){
      const before=latency(key+'-live'), after=latency(key+'-view')
      const delta=before ? 100*(after-before)/before : null
      const change=delta===null?'':Math.abs(delta)<0.05?'unchanged':
        Math.abs(delta).toFixed(1)+'% '+(delta<0?'lower':'higher')
      const box=document.createElement('div')
      box.innerHTML=`<small>${label} · ${metric} with projection</small>
        <strong>${change}</strong><span>${fmt(before)} ms → ${fmt(after)} ms</span>`
      effect.append(box)
    }
  }
  const largest = Math.max(...rows.map(r=>r[metric]))
  const end = Math.ceil(Math.max(...rows.map(r=>r.max)))
  $('serial').setAttribute('aria-pressed',clients===1)
  $('parallel').setAttribute('aria-pressed',clients===4)
  $('caption').textContent = rows[0].samples.length+' reads per path · Lower is faster'
  const group = (r,content,value) =>
    `<div class="sample" style="--color:${colors[r.engine]}">${engines[r.engine]}${content}<strong>${value}</strong></div>`
  $('bars').innerHTML = rows.map(r=>group(r,
    `<div class="track"><i style="width:${100*r[metric]/largest}%"></i></div>`,fmt(r[metric])+' ms')).join('')
  $('distribution').innerHTML = rows.map(r=>{
    const dots=r.samples.map((t,i)=>`<i title="Read ${i+1} · ${t.toFixed(3)} ms" style="left:${100*t/end}%;top:${(i*7)%24}px"></i>`).join('')
    return group(r,'<div class="dots">'+dots+'</div>','0–'+end+' ms')
  }).join('')
  $('rows').innerHTML = rows.map(r=>`<tr><td>${engines[r.engine]}</td>${['p50','p95','p99','max','ops'].map(k=>'<td>'+fmt(r[k])+'</td>').join('')}<td>${r.errors}</td></tr>`).join('')
  $('source').innerHTML = run.run ? `<a href="${repo}/actions/runs/${run.run}">Actions run #${run.run}</a> · <a href="${repo}/commit/${run.sha}">${run.sha.slice(0,7)}</a>` : 'Original local cluster · Recorded sample'
}
async function selectRun(){
  const path='runs/'+$('runs').value
  const data=await get(path)
  if(path!=='runs/'+$('runs').value) return
  run=data
  $('download').href=path
  render()
}
const actions = {open:'Open headcounts',pay:'Compensation'}
let grants = []
function editPolicy(){
  const user=chart.users.find(u=>u.id===$('viewer').value)
  grants=structuredClone(user.grants)
  $('rules').replaceChildren()
  for(const [action,label] of Object.entries(actions)){
    let rule=grants.find(g=>g.action===action)
    const enabled=!!rule
    if(!rule){
      rule={action,team:'*',track:'*',maxLevel:8}
      grants.push(rule)
    }
    rule.enabled=enabled
    const row=document.createElement('div')
    row.className='rule'
    row.innerHTML='<label><input type="checkbox"> '+label+'</label>'
    const toggle=row.querySelector('input')
    toggle.checked=enabled
    for(const [field,values] of Object.entries({
      team:['*',...chart.teams],track:['*','IC','M'],maxLevel:[1,2,3,4,5,6,7,8]
    })){
      const select=document.createElement('select')
      select.setAttribute('aria-label',label+' '+field)
      for(const value of values){
        const text=field==='maxLevel'?'Through level '+value:
          field==='team'?(value==='*'?'All departments':value):
          ({'*':'All tracks',IC:'Individual contributor',M:'Management'})[value]
        select.add(new Option(text,value,false,rule[field]===value))
      }
      select.disabled=!enabled
      select.onchange=()=>{
        rule[field]=field==='maxLevel'?Number(select.value):select.value
        draw()
      }
      row.append(select)
    }
    toggle.onchange=()=>{
      rule.enabled=toggle.checked
      for(const select of row.querySelectorAll('select')) select.disabled=!rule.enabled
      draw()
    }
    $('rules').append(row)
  }
  draw()
}
function allows(action,row){
  return grants.some(g=>g.enabled && g.action===action &&
    (g.team==='*'||g.team===row.team) && (g.track==='*'||g.track===row.track) &&
    row.grade>=1 && row.grade<=g.maxLevel)
}
function describe(row){
  const pay=allows('pay',row)?'<strong class="pay">$'+row.salary.toLocaleString('en-US')+'</strong>':''
  return '<small>'+row.team+' · '+row.track+row.grade+'</small>'+pay
}
const money=n=>'$'+n.toLocaleString('en-US')
function summary(person){
  const parts=new Map()
  for(const [[team,track,grade],[employees,vacancies,payroll,budget]] of chart.groups[Number(person.id.slice(4))]){
    const key=track+grade
    const row=parts.get(key)||{employees:0,open:0,payroll:0,budget:0}
    const attrs={team,track,grade}
    const pay=allows('pay',attrs), open=allows('open',attrs)
    row.employees+=employees
    if(open) row.open+=vacancies
    if(pay) row.payroll+=payroll
    if(open && pay) row.budget+=budget
    if(row.employees || row.open) parts.set(key,row)
  }
  const sum=k=>Array.from(parts.values()).reduce((n,row)=>n+row[k],0)
  return {employees:sum('employees'),open:sum('open'),payroll:sum('payroll'),budget:sum('budget'),
          cost:sum('payroll')+sum('budget'),parts}
}
function showTotals(root){
  const s=summary(root)
  $('scope').textContent=root.name+' · Full subtree'
  $('totals').innerHTML=[['Employees',s.employees.toLocaleString('en-US')],['Openings',s.open],
    ['Payroll',money(s.payroll)],['Budget',money(s.budget)],['Visible cost',money(s.cost)]]
    .map(([label,value])=>`<div><small>${label}</small><strong>${value}</strong></div>`).join('')
  $('grades').innerHTML=Array.from(s.parts).sort(([a],[b])=>a.localeCompare(b)).map(([label,v])=>
    `<tr><td>${label}</td><td>${v.employees}</td><td>${v.open}</td><td>${money(v.payroll)}</td><td>${money(v.budget)}</td></tr>`).join('')
}
function draw(){
  if(!chart) return
  const depth=Number($('depth').value)
  const people=new Map(chart.people.filter(p=>p.level<=depth).map(p=>[p.id,p]))
  const root=people.get(focusId)||chart.people[0]
  const reports=p=>p.children.map(id=>people.get(id)).filter(Boolean)
  showTotals(root)
  let employees=0, openings=0, amounts=0
  const card=p=>{
    const totals=summary(p)
    const roles=p.roles.filter(r=>allows('open',r))
    employees++
    openings+=roles.length
    amounts+=[p,...roles].filter(r=>allows('pay',r)).length
    return `<div class="${p===root?'top':''}"><button data-id="${p.id}" class="person ${p===root?'lead':''}">
      <b>${p.name.split(' ').map(n=>n[0]).join('')}</b><span>${p.name}<small>${p.title}</small>${describe(p)}<small class="subcost">Team · ${totals.employees} staff · ${totals.open} open<br>${money(totals.cost)} visible</small></span></button>
      ${roles.map(r=>`<div class="opening" data-role="${r.request_id}">Open · ${r.request_id}${describe(r)}</div>`).join('')}</div>`
  }
  const branch=p=>card(p)+(reports(p).length?'<div class="nested">'+reports(p).map(branch).join('')+'</div>':'')
  const children=reports(root).map((p,i)=>`<div class="branch" style="--tint:${['#dceaff','#efdefa','#ffebca','#c8eed3'][i]}">${branch(p)}</div>`).join('')
  $('canvas').innerHTML=card(root)+(children?'<div class="branches">'+children+'</div>':'')
  $('counts').textContent=employees+' employees · '+openings+' visible openings · '+amounts+' visible pay amounts'
  $('reset').hidden=!root.level
  $('detail').textContent=root.name+' · '+root.id+' · '+root.children.length+' direct reports · '+root.roles.filter(r=>allows("open",r)).length+' visible openings'+(depth===root.level?' · Depth limit reached':'')
}
function route(){
  const active=['mixed','projections','chart','method'].includes(location.hash.slice(1))?location.hash.slice(1):'benchmarks'
  for(const tab of document.querySelectorAll('nav a')){
    const id=tab.hash.slice(1)
    $(id).hidden=active!==id
    if(active===id)tab.setAttribute('aria-current','page')
    else tab.removeAttribute('aria-current')
  }
  document.title=$(active).querySelector('h1').textContent+' · Canopy'
  window.scrollTo(0,0)
}
function fail(e){$('error').textContent=e.message}
$('runs').onchange=()=>selectRun().catch(fail)
$('serial').onclick=()=>{clients=1;render()}
$('parallel').onclick=()=>{clients=4;render()}
$('metric').onchange=render
$('reset').onclick=$('depth').onchange=()=>{focusId=null;draw()}
$('canvas').onclick=e=>{
  const button=e.target.closest('[data-id]')
  if(button){focusId=button.dataset.id;draw();$('scope').scrollIntoView({block:'nearest'})}
}
window.onhashchange=route
route()
get('chart.json').then(data=>{
  chart=data
  for(const u of chart.users) $('viewer').add(new Option(u.name,u.id))
  $('viewer').value='partner'
  $('viewer').onchange=$('restore').onclick=editPolicy
  editPolicy()
}).catch(fail)
get('index.json').then(index=>{
  for(const item of index){
    const label=(item.finance?'Financials':item.viewer?'ABAC':'Baseline')+' · '+(item.id?'Actions':'Local')+' · '+new Date(item.date).toLocaleString()
    $('runs').add(new Option(label,item.file))
  }
  const requested=new URLSearchParams(location.search).get('run')
  if(index.some(item=>item.file===requested)) $('runs').value=requested
  return selectRun()
}).catch(fail)

let mixedRun, writePct=20, contract='strict'
const descriptions={
  read:'From the start of the chart read through the final permission check. Response verification and HTTP are outside the timer.',
  ack:'One source update, including any wait for projection completion.',
  visible:'From the first write until a probe sees the full burst in the financial data. Includes the confirming read.',
  catchup:'From the final acknowledgement until the confirming probe finishes. This includes the read itself, even when already current.'
}
function drawMixed(){
  if(!mixedRun)return
  const paired=mixedRun.workload==='paired'
  const three=mixedRun.workload==='three-way'
  $('trials').hidden=!three
  const all=mixedRun.results.filter(r=>r.writePercent===writePct && (!three || r.trial===+$('trial').value))
  if(three){
    const order=['pg-tx','pg-worker','rama-view','pg-early']
    all.sort((a,b)=>order.indexOf(a.engine)-order.indexOf(b.engine))
  }
  const rows=all.filter(r=>!paired || r.contract===contract)
  const metric=$('which').value, rank=$('rank').value
  const max=Math.max(...rows.map(r=>r[metric][rank]))
  $('paired').hidden=!paired
  if(paired){
    for(const b of $('contract').children)b.setAttribute('aria-pressed',b.dataset.mode===contract)
    $('ackHeader').textContent='Write '+rank+' · ms'
    $('readHeader').textContent='Read '+rank+' · ms'
    $('comparison').innerHTML=['pg-view','rama-view'].map(id=>{
      const pair=['original','strict'].map(mode=>all.find(r=>r.engine===id && r.contract===mode))
      const change=k=>pair.map(r=>fmt(r[k][rank])).join(' → ')
      return `<tr><td>${engines[id]}</td><td>${change('ack')}</td><td>${change('read')}</td><td>${pair.map(r=>r.stale).join(' → ')} of ${pair[0].trace.length}</td></tr>`
    }).join('')
  }
  $('guarantee').textContent=three
    ? 'PG transaction, PG worker and Rama wait for projected data. PG early is a source-only control that can return stale totals.'
    : paired && contract==='strict'
    ? 'Both backends wait for projection completion. All '+rows.flatMap(r=>r.probes).length+' first post-burst reads were current.'
    : 'PostgreSQL acknowledges the source commit without waiting for the worker. Rama waits for stream processing.'
  const writes=writePct/5, reads=20-writes, round=Number($('burst').value)-1
  for(const button of $('mix').children)button.setAttribute('aria-pressed',+button.dataset.pct===writePct)
  $('mixText').textContent=reads*10+' chart reads and '+writes*10+' data writes per path. Each burst also changes access once.'
  $('mixedBars').innerHTML=rows.map(r=>{
    const v=r[metric][rank]
    return `<div class="sample" style="--color:${colors[r.engine]}">${engines[r.engine]}<div class="track"><i style="width:${100*v/max}%"></i></div><strong>${fmt(v)} ms</strong></div>`
  }).join('')
  $('explain').textContent=descriptions[metric]+' '+rows[0][metric].samples.length+' samples per path. Table times use '+rank+'.'
  $('mixedTable').innerHTML=rows.map(r=>`<tr><td>${engines[r.engine]}</td>${['read','ack','visible'].map(k=>'<td>'+fmt(r[k][rank])+'</td>').join('')}<td>${fmt(r.ops)}</td><td>${r.stale} / ${reads*10}</td><td>${r.violations}</td></tr>`).join('')
  $('number').textContent=round+1
  const changes=mixedRun.events.slice(round*writes,(round+1)*writes)
  $('events').textContent=(round%2?'Engineering HR access granted':'Engineering HR access revoked')+' · '+changes.map(e=>e.kind+' '+e.id).join(' · ')
  $('versions').innerHTML=rows.map(r=>{
    const blocks=r.trace.slice(round*reads,(round+1)*reads).map(t=>{
      const label=`${t.viewer} · required v${t.required} · returned v${t.version}`
      return `<i class="${t.version<t.required?'late':''}" tabindex="0" title="${label}" aria-label="${label}"></i>`
    }).join('')
    return `<div><b>${engines[r.engine]}</b><span>${blocks}</span></div>`
  }).join('')
  $('checks').textContent=rows.reduce((n,r)=>n+r.violations,0)+' response mismatches across '+reads*40+' reads. Each path also passed a forced in-flight revocation check.'
}
async function loadMixed(){
  const path='runs/'+$('mixedRun').value
  const data=await get(path)
  if(path!=='runs/'+$('mixedRun').value)return
  mixedRun=data
  $('which').value=data.workload==='mixed'?'read':'ack'
  contract='strict'
  $('mixedJSON').href=path
  $('mixedLink').hidden=!data.run
  $('mixedLink').href=repo+'/actions/runs/'+data.run
  $('mixedLink').textContent='Actions run #'+data.run
  $('pending').hidden=true
  $('mixedBody').hidden=false
  drawMixed()
}
$('contract').onclick=e=>{if(e.target.dataset.mode){contract=e.target.dataset.mode;drawMixed()}}
$('mix').onclick=e=>{if(e.target.dataset.pct){writePct=+e.target.dataset.pct;drawMixed()}}
$('trial').onchange=$('which').onchange=$('rank').onchange=$('burst').oninput=drawMixed
$('mixedRun').onchange=()=>loadMixed().catch(fail)
get('mixed.json').then(index=>{
  if(!index.length){$('pending').textContent='Waiting for the first validated run.';return}
  for(const item of index)$('mixedRun').add(new Option(({'three-way':'Three-way',paired:'Paired',mixed:'Original'}[item.workload])+' · '+new Date(item.date).toLocaleString(),item.file))
  const requested=new URLSearchParams(location.search).get('run')
  if(index.some(item=>item.file===requested)) $('mixedRun').value=requested
  return loadMixed()
}).catch(fail)

const projectionNames={manual:'Handwritten SQL',generated:'Generated SQL',rama:'Rama stream'}
const projectionColors={manual:colors['pg-view'],generated:colors['pg-live'],rama:colors['rama-view']}
function showProjection(runs){
  const run=runs[$('projectionRun').selectedIndex]
  const scenario=$('scenario').value, rank=$('projectionRank').value
  const rows=run.rows.filter(r=>r.scenario===scenario)
  const max=Math.max(...rows.map(r=>r['ack'+rank]))
  const dims=scenario==='base'?'':' :band'
  const rate={benefits:10,revised:15}[scenario]
  const measure=rate?' [:benefits '+rate+']':''
  $('definition').textContent=`{:dimensions [:team :track :grade${dims}]
 :measures [:n :vacancies :payroll :budget${measure}]}`
  $('projectionBars').innerHTML=rows.map(r=>{
    const value=r['ack'+rank]
    return `<div class="sample" style="--color:${projectionColors[r.engine]}">${projectionNames[r.engine]}<div class="track"><i style="width:${100*value/max}%"></i></div><strong>${fmt(value)} ms</strong></div>`
  }).join('')
  $('projectionRows').innerHTML=rows.map(r=>`<tr><td>${projectionNames[r.engine]}</td><td>${fmt(r['ack'+rank])}</td><td>${fmt(r['read'+rank])}</td><td>${fmt(r.build)}</td><td>${r.sqlRows==null?'—':r.sqlRows.toFixed(3)}</td></tr>`).join('')
  $('projectionDownload').href='runs/'+run.file
}
get('projections.json').then(runs=>{
  if(!runs.length)return
  for(const run of runs)$('projectionRun').add(new Option(new Date(run.date).toLocaleString(),run.file))
  for(const id of ['projectionRun','scenario','projectionRank'])$(id).onchange=()=>showProjection(runs)
  showProjection(runs)
}).catch(fail)
