const $ = id => document.getElementById(id)
const engines = {pg:'PostgreSQL',bounded:'Rama bounded',broad:'Rama broad'}
const colors = {pg:'#0b8066',bounded:'#3567bd',broad:'#8b56ae'}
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
  $('workload').textContent=(run.viewer?'Runtime ABAC · Engineering HR':'Unrestricted baseline')+' · '+run.people+' people · '+run.roles+' visible openings · PostgreSQL and a real Rama cluster'
  const rows = run.results.filter(r=>r.clients===clients)
  const metric = $('metric').value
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
function draw(){
  if(!chart) return
  const depth=Number($('depth').value)
  const people=new Map(chart.people.filter(p=>p.level<=depth).map(p=>[p.id,p]))
  const root=people.get(focusId)||chart.people[0]
  const reports=p=>p.children.map(id=>people.get(id)).filter(Boolean)
  const card=p=>`<button data-id="${p.id}" class="person ${p===root?'lead':''}"><b>${p.name.split(' ').map(n=>n[0]).join('')}</b><span>${p.name}<small>${p.title}</small></span></button>`
  const branch=p=>card(p)+(reports(p).length?'<div class="nested">'+reports(p).map(branch).join('')+'</div>':'')
  const children=reports(root).map((p,i)=>`<div class="branch" style="--tint:${['#dceaff','#efdefa','#ffebca','#c8eed3'][i]}">${branch(p)}</div>`).join('')
  $('canvas').innerHTML=card(root)+(children?'<div class="branches">'+children+'</div>':'')
  $('reset').hidden=!root.level
  $('detail').textContent=root.name+' · '+root.id+' · '+root.children.length+' direct reports · '+root.roles.length+' open role'+(depth===root.level?' · Depth limit reached':'')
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
  if(button){focusId=button.dataset.id;draw();$('canvas').scrollIntoView({block:'nearest'})}
}
window.onhashchange=route
route()
get('chart.json').then(data=>{chart=data;draw()}).catch(fail)
get('index.json').then(index=>{
  for(const item of index){
    const label=(item.viewer?'ABAC':'Baseline')+' · '+(item.id?'Actions':'Local')+' · '+new Date(item.date).toLocaleString()
    $('runs').add(new Option(label,item.file))
  }
  return selectRun()
}).catch(fail)
