const $ = id => document.getElementById(id)
const engines = {pg:'PostgreSQL',bounded:'Rama bounded',broad:'Rama broad'}
Object.assign(engines,{'pg-live':'PG runtime','pg-view':'PG projection','rama-live':'Rama runtime','rama-view':'Rama projection'})
const colors = {pg:'#0b8066',bounded:'#3567bd',broad:'#8b56ae'}
Object.assign(colors,{'pg-live':'#0b8066','pg-view':'#0b5252','rama-live':'#3567bd','rama-view':'#67459c'})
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
  const active=['chart','method'].includes(location.hash.slice(1))?location.hash.slice(1):'benchmarks'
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
