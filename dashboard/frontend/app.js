/* GreenGrid | Custom Streamlit component. All displayed values come from Gold analytics. */
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const nfmt=new Intl.NumberFormat('en-GB',{maximumFractionDigits:1});
const fmt=(v,dec=1)=>v==null||!Number.isFinite(Number(v))?'N/A':Number(v).toLocaleString('en-GB',{minimumFractionDigits:dec,maximumFractionDigits:dec});
const names={'Solar Photovoltaics':'Solar','Wind Offshore':'Offshore wind','Wind Onshore':'Onshore wind'};
const colour=(d,t)=>d.colours[t]||'#91baca';
const dateLabel=s=>new Intl.DateTimeFormat('en-GB',{day:'numeric',month:'short',year:'numeric',timeZone:'UTC'}).format(new Date(String(s).slice(0,10)+'T00:00:00Z'));
const name=(t)=>names[t]||t;
const intervalToggle=()=>`<div class="period-toggle" role="group" aria-label="Aggregation interval">${['Daily','Weekly','Monthly'].map(x=>`<button data-interval="${x}" class="${x==='Monthly'?'active':''}" aria-pressed="${x==='Monthly'}">${x}</button>`).join('')}</div>`;
const plot=(id)=>`<div class="plot-wrap"><canvas id="${id}" role="img" aria-label="Analytical chart"></canvas><div class="chart-tooltip" role="status"></div></div>`;
const chip=(value,label)=>`<div class="metric-chip"><strong>${esc(value)}</strong><span>${esc(label)}</span></div>`;
const kpi=(label,value)=>`<div class="detail-kpi"><div class="name">${esc(label)}</div><strong>${esc(value)}</strong></div>`;
const detailCard=(title,content,full=false)=>`<section class="card detail-card ${full?'full':''}"><h2>${esc(title)}</h2>${content}</section>`;
const qIcon={'Generation':'ϟ','Market prices':'£','Weather':'☁','Valuation':'◈'};
function qualityTiles(d){return d.quality.map(q=>`<div class="quality-tile"><div class="quality-top"><span class="quality-icon" aria-hidden="true">${qIcon[q.Dataset]||'◈'}</span><span class="quality-pct">${fmt(q['Coverage (%)'],2)}%</span></div><div><div class="quality-label">${esc(q.Dataset)}</div><div class="quality-missing">${fmt(q.Missing,0)} unavailable</div></div></div>`).join('')}
function filterMarkup(d){if(d.page==='Assets')return `<div class="filter-popover" id="filters" role="dialog" aria-label="Asset filters"><h3>Asset filters</h3><label>Development status</label><div class="filter-options">${d.statuses.map(s=>`<label><input type="checkbox" data-status value="${esc(s)}" ${d.selected_statuses.includes(s)?'checked':''}>${esc(s)}</label>`).join('')}</div><label>Technology</label><div class="filter-options">${d.asset_technologies.map(s=>`<label><input type="checkbox" data-asset-tech value="${esc(s)}" ${d.selected_asset_technologies.includes(s)?'checked':''}>${esc(s)}</label>`).join('')}</div><p class="filter-warning" id="filter-warning"></p><button class="apply" id="apply-filters">Apply filters</button></div>`;
return `<div class="filter-popover" id="filters" role="dialog" aria-label="Technology filters"><h3>Technology filters</h3><label>Technology</label><div class="filter-options">${d.technologies.map(t=>`<label><input type="checkbox" data-tech value="${esc(t)}" ${d.selected.includes(t)?'checked':''}>${esc(t)}</label>`).join('')}</div><p class="filter-warning" id="filter-warning"></p><button class="apply" id="apply-filters">Apply filters</button></div>`}
function dateControls(d){
    if(d.page==='Assets')return '';
    return `<div class="date-controls" role="group" aria-label="Settlement date range">
        <label for="start-date">From<input id="start-date" type="date" value="${esc(d.range.start)}" min="${esc(d.range.min)}" max="${esc(d.range.max)}"></label>
        <label for="end-date">To<input id="end-date" type="date" value="${esc(d.range.end)}" min="${esc(d.range.min)}" max="${esc(d.range.max)}"></label>
        <button id="apply-dates" class="date-apply" title="Apply settlement date range">Apply</button>
        <span id="date-warning" class="date-warning" role="alert"></span>
    </div>`;
}
const GENERATION_MODES={
    total:{label:'Total generation',unit:'GWh',field:'generation_gwh',note:'Observed generation in each interval; missing values omitted.'},
    change:{label:'Generation change',unit:'GWh',field:'change_gwh',note:'Change vs previous selected interval; partial intervals retained.'},
    average:{label:'Average daily generation',unit:'GWh/day',field:'avg_daily_gwh',note:'Observed GWh divided by selected calendar days; not adjusted for missing observations.'},
};
function generationModeMarkup(){
    return `<select id="generation-mode" class="generation-mode" aria-label="Generation chart measure">${Object.entries(GENERATION_MODES).map(([key,value])=>`<option value="${key}" ${key==='change'?'selected':''}>${esc(value.label)}</option>`).join('')}</select>`;
}
function headerMarkup(d){const title={'Overview':'Performance Monitoring','Generation':'Renewable Generation','Market':'Market Analytics','Assets':'Renewable Asset Landscape','Data quality':'Data Reliability'}[d.page];return `<header class="header"><div class="leftnav"><div class="brand"><span class="brand-mark">G</span>GreenGrid</div><nav class="nav" aria-label="Main navigation">${d.pages.map(p=>`<button data-page="${esc(p)}" class="pill ${p===d.page?'active':''}" ${p===d.page?'aria-current="page"':''}>${esc(p)}</button>`).join('')}</nav></div><div class="status"><span class="status-dot"></span>Databricks Gold</div></header><section class="toolbar"><div><h1 class="title">${title}</h1><div class="subtitle">${d.page==='Assets'?'REPD · October 2026 snapshot':`${dateLabel(d.range.start)} – ${dateLabel(d.range.end)} · ${d.selected.length} selected technologies`}</div></div><div class="toolbar-controls">${dateControls(d)}<div class="tools"><button id="filter-button" class="pill tool circle" aria-label="${d.page==='Assets'?'Asset filters':'Technology filters'}" title="${d.page==='Assets'?'Asset filters':'Technology filters'}" aria-expanded="false"><span class="funnel-icon" aria-hidden="true"></span></button><button class="pill tool" id="refresh-button"><span class="tool-icon">↻</span> Refresh</button><button class="pill tool" id="export-button"><span class="tool-icon">⇩</span> Export report</button>${filterMarkup(d)}</div></div></section>`}
function mixSegments(d){
    const order=['Solar Photovoltaics','Wind Offshore','Wind Onshore'];
    const rows=d.mix.filter(x=>Number.isFinite(Number(x.observed_generation_mwh))&&Number(x.observed_generation_mwh)>0)
        .sort((a,b)=>order.indexOf(a.technology)-order.indexOf(b.technology));
    const total=rows.reduce((sum,x)=>sum+Number(x.observed_generation_mwh),0);
    let start=-Math.PI/2;
    return rows.map(item=>{
        const value=Number(item.observed_generation_mwh),share=value/total,end=start+share*Math.PI*2;
        const segment={technology:item.technology,value,share,start,end,colour:colour(d,item.technology)};
        start=end;return segment;
    });
}
function mixLegendMarkup(d){
    const segments=mixSegments(d);
    if(!segments.length)return '<p class="mix-empty">No positive observed generation.</p>';
    return `<div class="mix-legend" role="group" aria-label="Select a technology to inspect its generation share">${segments.map(seg=>
        `<button type="button" class="mix-item" data-mix-tech="${esc(seg.technology)}" aria-pressed="false" aria-label="${esc(name(seg.technology))}: ${fmt(seg.value/1e6,1)} TWh, ${fmt(seg.share*100,1)} percent of observed generation"><span class="mix-swatch" style="background:${esc(seg.colour)}"></span><span class="mix-name">${esc(name(seg.technology))}</span><strong>${fmt(seg.value/1e6,1)} TWh</strong><span class="mix-share">${fmt(seg.share*100,1)}%</span></button>`).join('')}</div>`;
}
function overviewMarkup(d){const w=d.weather,s=d.summary;return `<div class="row top"><section class="card weather" aria-label="Representative weather snapshot"><div class="card-head"><h2>Weather Snapshot</h2><span class="date-chip">${esc(w.date)}</span></div><div class="large-temperature">${esc(w.temperature)}</div><div class="sample-label">${esc(w.label)}</div><div class="weather-tiles"><div class="weather-tile"><div class="label">Cloud<br>cover</div>${d.images.cloud?`<img class="icon" alt="" src="${esc(d.images.cloud)}">`:''}<div><div class="value">${esc(w.cloud_cover)}</div><div class="label-detail">${esc(w.cloud_label)}</div></div></div><div class="weather-tile"><div class="label">Wind<br>speed</div>${d.images.wind?`<img class="icon" alt="" src="${esc(d.images.wind)}">`:''}<div><div class="value">${esc(w.wind)}</div><div class="label-detail">${esc(w.wind_label.split(' · ')[0])}</div></div></div></div></section><section class="card chart-card"><div class="card-head"><h2>Generation</h2><div class="generation-chart-controls">${generationModeMarkup()}${intervalToggle()}</div></div>${plot('change-chart')}<p class="plot-note" id="change-note"></p></section></div><div class="row bottom"><section class="card performance"><p class="kicker">Renewable Energy</p><div class="headline">${esc(s.generation)}<br>observed generation</div><p class="desc">Great Britain · wind and solar</p><div class="chips">${chip(s.value,'Indicative market value')}${chip(s.capture,'Benchmark capture price')}${chip(s.priced,'Priced generation')}${chip(s.coverage,'Generation coverage')}</div></section><section class="card mix-card"><h2>Generation Mix</h2><div class="donut-area"><canvas class="donut-canvas" id="donut-chart" role="img" aria-label="Observed electricity generation by technology. Hover over a slice or select a technology below for details."></canvas><div class="chart-tooltip mix-tooltip" aria-hidden="true"></div></div>${mixLegendMarkup(d)}<span class="mix-sr-only" id="mix-status" role="status" aria-live="polite"></span></section><section class="card quality-card"><h2>Data Reliability</h2><p class="quality-sub">Technology-period coverage</p><div class="quality-tiles">${qualityTiles(d)}</div></section></div>`}
function table(rows,cols){if(!rows.length)return '<div class="detail-note">No records match these filters.</div>';return `<div class="table-wrap"><table><thead><tr>${cols.map(c=>`<th>${esc(c[1])}</th>`).join('')}</tr></thead><tbody>${rows.map(r=>`<tr>${cols.map(c=>`<td>${esc(r[c[0]]==null?'N/A':typeof r[c[0]]==='number'?fmt(r[c[0]],c[0]==='project_count'||c[0]==='projects_without_valid_capacity'||c[0]==='Expected'||c[0]==='Available'||c[0]==='Missing'?0:2):r[c[0]])}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`}
function bars(rows,key,label){const max=Math.max(0,...rows.map(r=>r[key]??0));return `<div class="bars">${rows.map(r=>`<div class="bar-row"><span>${esc(r[label]??'Unknown')}</span><div class="bar-track"><div style="width:${max>0?Math.max(0,Math.min(100,100*(r[key]??0)/max)):0}%"></div></div><span class="bar-number">${fmt(r[key],0)} MW</span></div>`).join('')}</div>`}
function detailMarkup(d){if(d.page==='Generation')return `<div class="detail-kpis">${kpi('Observed generation',d.summary.generation)}${kpi('Generation coverage',d.summary.coverage)}${kpi('Priced generation',d.summary.priced)}</div><div class="detail-grid"><section class="card detail-card full"><div class="card-head"><h2>Generation by technology</h2>${intervalToggle()}</div>${plot('detail-gen')}<div class="detail-legend" id="gen-legend"></div><p class="detail-note">Observed generation (GWh). Missing observations are not zero-filled.</p></section><section class="card detail-card full"><div class="card-head"><h2>Representative weather trends</h2><select class="select" id="weather-select" aria-label="Weather indicator"><option value="average_wind_speed_ms">Wind speed (m/s)</option><option value="average_radiation_wm2">Solar radiation (W/m²)</option><option value="average_temperature_c">Temperature (°C)</option><option value="average_cloud_cover_pct">Cloud cover (%)</option></select></div>${plot('detail-weather')}<div class="detail-legend" id="weather-legend"></div><p class="detail-note">Capacity-weighted representative clusters, not asset-level measurements.</p></section></div>`;
if(d.page==='Market')return `<div class="detail-kpis">${kpi('Indicative market value',d.summary.value)}${kpi('Benchmark capture price',d.summary.capture)}${kpi('Priced generation',d.summary.priced)}</div><div class="detail-grid">${detailCard('Daily benchmark electricity price',plot('detail-price')+'<p class="detail-note">One benchmark per settlement date; negative prices retained.</p>',true)}${detailCard('Monthly capture prices',plot('detail-capture')+'<div class="detail-legend" id="capture-legend"></div>')}${detailCard('Monthly indicative market value',plot('detail-value')+'<div class="detail-legend" id="value-legend"></div>')}</div><p class="detail-note">Capture price is the indicative market value divided by priced generation, not realised project revenue.</p>`;
if(d.page==='Assets')return `<div class="detail-kpis">${kpi('Projects',d.asset_summary.projects)}${kpi('Known capacity',d.asset_summary.capacity)}${kpi('Projects without valid capacity',d.asset_summary.missing)}</div><div class="detail-grid">${detailCard('Known project capacity by country',bars(d.asset_country,'known_capacity_mw','country'))}${detailCard('Known capacity by technology · top 8',bars(d.asset_types.slice(0,8),'known_capacity_mw','technology'))}${detailCard('Project capacity records',table(d.asset_rows,[['technology','Technology'],['country','Country'],['development_status','Status'],['project_count','Projects'],['known_capacity_mw','Known MW'],['projects_without_valid_capacity','Unknown capacity']]),true)}</div><p class="detail-note">Non-operational project statuses do not represent operating capacity. Public REPD snapshot, not an owned portfolio.</p>`;
if(d.page==='Data quality')return `<div class="detail-kpis" style="grid-template-columns:repeat(4,minmax(0,1fr))">${d.quality.map(q=>kpi(q.Dataset,fmt(q['Coverage (%)'],2)+'%')).join('')}</div><div class="detail-grid">${detailCard('Completeness reconciliation',table(d.quality,[['Dataset','Dataset'],['Expected','Expected'],['Available','Available'],['Missing','Missing'],['Coverage (%)','Coverage (%)']]),true)}${detailCard('Monthly data availability',plot('detail-quality')+'<div class="detail-legend" id="quality-legend"></div>',true)}</div><p class="detail-note">Coverage counts technology-settlement periods. Valuation requires generation and price; missing data remains missing. This is analytical availability, not a live pipeline health check.</p>`;return ''}
function footerMarkup(d){return `<footer class="footer">Latest available weather, not live conditions · Market value is indicative · Missing observations remain missing<span>Sources: DESNZ REPD · Elexon · Weather by Open-Meteo.com · Databricks Gold</span></footer>`}
function csvExport(rows){if(!rows?.length)return;const fields=Object.keys(rows[0]);const cell=v=>{let s=String(v??'');if(typeof v==='string'&&/^[=+\-@\t\r]/.test(s))s="'"+s;return '"'+s.replace(/"/g,'""')+'"'};const text=[fields.map(cell).join(','),...rows.map(r=>fields.map(k=>cell(r[k])).join(','))].join('\r\n');const url=URL.createObjectURL(new Blob([text],{type:'text/csv;charset=utf-8'}));const a=document.createElement('a');a.href=url;a.download='greengrid-analytical-report.csv';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000)}
function setupCanvas(canvas,draw,disposers){const ctx=canvas.getContext('2d');let hits=[];const tip=canvas.parentElement.querySelector('.chart-tooltip');function repaint(){const rect=canvas.getBoundingClientRect();if(rect.width<10||rect.height<10)return;let ratio=window.devicePixelRatio||1;canvas.width=Math.round(rect.width*ratio);canvas.height=Math.round(rect.height*ratio);ctx.setTransform(ratio,0,0,ratio,0,0);ctx.clearRect(0,0,rect.width,rect.height);hits=draw(ctx,rect.width,rect.height)||[]}
const show=e=>{if(!tip)return;const r=canvas.getBoundingClientRect(),x=e.clientX-r.left;let h=hits.find(h=>x>=h.x1&&x<h.x2);if(!h){tip.style.display='none';return}tip.innerHTML=`<strong>${esc(h.label)}</strong>${h.lines.map(v=>`<div>${esc(v)}</div>`).join('')}`;tip.style.display='block';tip.style.left=Math.max(0,Math.min(r.width-tip.offsetWidth,x+12))+'px';tip.style.top=Math.max(0,Math.min(r.height-tip.offsetHeight,e.clientY-r.top-30))+'px'};const hide=()=>{if(tip)tip.style.display='none'};canvas.addEventListener('pointermove',show);canvas.addEventListener('pointerdown',show);canvas.addEventListener('pointerleave',hide);const observer=new ResizeObserver(repaint);observer.observe(canvas);disposers.push(()=>{observer.disconnect();canvas.removeEventListener('pointermove',show);canvas.removeEventListener('pointerdown',show);canvas.removeEventListener('pointerleave',hide)});repaint();return repaint}
function plotLabel(s,frequency){const dt=new Date(String(s).slice(0,10)+'T00:00:00Z');return new Intl.DateTimeFormat('en-GB',frequency==='Monthly'?{month:'short',year:'2-digit',timeZone:'UTC'}:{day:'numeric',month:'short',timeZone:'UTC'}).format(dt)}
function niceMax(v){if(v<=0)return 1;const unit=10**Math.floor(Math.log10(v));const r=v/unit;const mult=[1,1.25,1.5,2,2.5,3,4,5,6,8,10].find(x=>x>=r)||10;return mult*unit}
function roundBar(ctx,x,y,w,h,r){if(h<=0||w<=0)return;ctx.beginPath();if(typeof ctx.roundRect==='function')ctx.roundRect(x,y,w,h,Math.min(r,w/2,h/2));else ctx.rect(x,y,w,h);ctx.fill()}
// The chart uses exactly the values returned by the selected-date backend.
function generationChart(ctx,w,h,rows,mode,frequency){
    const config=GENERATION_MODES[mode],hits=[];
    if(!rows.length||w<100||h<65)return hits;
    const values=rows.map(row=>row[config.field]).filter(v=>v!=null&&Number.isFinite(v));
    const magnitude=values.reduce((max,v)=>Math.max(max,Math.abs(v)),0);
    const positiveTicks=mode==='change'?2:4;
    const high=niceMax((magnitude||1)/positiveTicks)*positiveTicks,low=mode==='change'?-high:0;
    const axisFormat=v=>v.toLocaleString('en-GB',{maximumFractionDigits:high<1?5:high<10?2:high<100?1:0});
    ctx.font='11px Avenir Next,Arial';
    const l=Math.max(46,ctx.measureText(axisFormat(high)).width+13,ctx.measureText(axisFormat(low)).width+13);
    const r=10,t=24,b=30,plotHeight=Math.max(1,h-t-b),plotWidth=Math.max(1,w-l-r);
    const y=v=>t+(high-v)/(high-low)*plotHeight,base=y(0);
    const step=plotWidth/rows.length,bw=Math.max(.4,Math.min(30,step*.64));
    ctx.textBaseline='middle';
    ctx.textAlign='left';ctx.fillStyle='#afc1ca';ctx.fillText(config.unit,l,8);
    const ticks=4;
    for(let i=0;i<=ticks;i++){
        const v=low+(high-low)*i/ticks,py=y(v);
        ctx.textAlign='right';ctx.fillStyle='#bdcbd3';ctx.fillText(axisFormat(v),l-7,py);
        ctx.strokeStyle=Math.abs(v)<1e-9?'rgba(203,226,235,.42)':'rgba(180,202,211,.12)';
        ctx.lineWidth=Math.abs(v)<1e-9?1.4:1;
        ctx.beginPath();ctx.moveTo(l,py);ctx.lineTo(w-r,py);ctx.stroke();
    }
    const maxLabels=Math.max(2,Math.floor(plotWidth/65));
    const labelEvery=Math.max(1,Math.ceil(rows.length/maxLabels));
    const signed=v=>v==null?'N/A':(v>0?'+':'')+fmt(v,2);
    for(let i=0;i<rows.length;i++){
        const row=rows[i],x=l+(i+.5)*step,v=row[config.field];
        if(v!=null&&Number.isFinite(v)){
            ctx.fillStyle=mode==='change'?(v<0?'#758590':'#91C8DF'):(mode==='average'?'#B5E778':'#91C8DF');
            if(v===0){ctx.fillRect(x-bw/2,base-1,bw,2)}
            else{roundBar(ctx,x-bw/2,Math.min(base,y(v)),bw,Math.abs(base-y(v)),Math.min(5,bw/2))}
        }
        if(i%labelEvery===0){
            ctx.fillStyle='#c1cdd3';ctx.textAlign='center';
            ctx.fillText(plotLabel(row.period,frequency),x,h-12);
        }
        const range=row.selected_start===row.selected_end?dateLabel(row.selected_start):`${dateLabel(row.selected_start)} – ${dateLabel(row.selected_end)}`;
        const lines=[
            `Observed: ${fmt(row.generation_gwh,2)} GWh`,
            `Previous interval: ${fmt(row.previous_gwh,2)} GWh`,
            `Change: ${signed(row.change_gwh)} GWh`,
            `Average daily: ${fmt(row.avg_daily_gwh,2)} GWh/day`,
            `Selected days: ${row.calendar_days}`,
        ];
        if(mode==='average')lines.push(`Previous daily avg: ${fmt(row.previous_avg_daily_gwh,2)} GWh/day`,`Daily avg change: ${signed(row.avg_daily_change_gwh)} GWh/day`);
        if(v==null)lines.unshift(mode==='change'&&i===0?'No previous interval in selection.':'Selected measure unavailable.');
        hits.push({x1:l+i*step,x2:l+(i+1)*step,label:range,lines});
    }
    if(!values.length){
        ctx.fillStyle='#b8c5cd';ctx.textAlign='center';
        ctx.fillText(mode==='change'?'Select at least two comparable intervals.':'No observed generation in this selection.',l+plotWidth/2,t+plotHeight/2);
    }
    return hits;
}
function donutGeometry(w,h){
    const r=Math.max(0,Math.min(w*.39,h*.39));
    return {x:w*.5,y:h*.50,r,stroke:Math.max(7,r*.19)};
}
function donutHit(segments,geometry,px,py){
    const {x,y,r,stroke}=geometry,dx=px-x,dy=py-y,dist=Math.hypot(dx,dy);
    if(r<=0||Math.abs(dist-r)>stroke*.8)return null;
    let angle=Math.atan2(dy,dx);
    if(angle< -Math.PI/2)angle+=Math.PI*2;
    return segments.find(seg=>angle>=seg.start&&angle<seg.end)||null;
}
function donut(ctx,w,h,segments,activeTech=null){
    const {x,y,r,stroke}=donutGeometry(w,h);
    const total=segments.reduce((sum,seg)=>sum+seg.value,0);
    const active=segments.find(seg=>seg.technology===activeTech);
    if(r<6)return;
    ctx.fillStyle='#52606c';ctx.beginPath();ctx.arc(x,y,Math.max(0,r-stroke*.82),0,Math.PI*2);ctx.fill();
    ctx.strokeStyle='#82909a66';ctx.lineWidth=.7;ctx.setLineDash([1,6]);ctx.beginPath();
    ctx.arc(x,y,Math.max(0,r-stroke*1.38),0,Math.PI*2);ctx.stroke();ctx.setLineDash([]);
    ctx.save();ctx.lineCap='butt';
    if(segments.length){
        for(const seg of segments){
            const size=seg.end-seg.start;
            const gap=segments.length>1?Math.min(.018,size/5):0;
            ctx.globalAlpha=(active&&seg!==active)?0.32:1;
            ctx.strokeStyle=seg.colour;
            ctx.lineWidth=seg===active?stroke*1.14:stroke;
            ctx.beginPath();ctx.arc(x,y,r,seg.start+gap,seg.end-gap);ctx.stroke();
        }
    }else{ctx.strokeStyle='#778895';ctx.lineWidth=stroke;ctx.beginPath();ctx.arc(x,y,r,0,Math.PI*2);ctx.stroke()}
    ctx.restore();
    const inner=Math.max(8,r-stroke*1.43),maxWidth=inner*1.82;
    const value=total>0?fmt((active?active.value:total)/1e6,2):'N/A';
    ctx.textAlign='center';ctx.textBaseline='middle';ctx.fillStyle='#f4f8fa';
    ctx.font=`500 ${Math.max(12,r*.32)}px Avenir Next,Arial`;
    ctx.fillText(value,x,y-(active?r*.24:r*.09),maxWidth);
    ctx.font=`${Math.max(9,r*.135)}px Avenir Next,Arial`;ctx.fillStyle='#d0d9dd';
    if(active){
        ctx.fillText(`TWh · ${fmt(active.share*100,1)}%`,x,y+r*.04,maxWidth);
        ctx.fillText(name(active.technology),x,y+r*.29,maxWidth);
    }else{ctx.fillText('TWh observed',x,y+r*.21,maxWidth)}
}
function setupDonut(root,d,disposers){
    const canvas=root.querySelector('#donut-chart'),buttons=[...root.querySelectorAll('[data-mix-tech]')];
    if(!canvas)return;
    const ctx=canvas.getContext('2d'),segments=mixSegments(d),tip=canvas.parentElement.querySelector('.mix-tooltip'),status=root.querySelector('#mix-status');
    let selected=null,hovered=null,focused=null,geometry=donutGeometry(0,0);
    const active=()=>hovered||focused||selected;
    const hideTip=()=>{if(tip)tip.style.display='none'};
    function redraw(){
        const rect=canvas.getBoundingClientRect();
        if(rect.width<10||rect.height<10)return;
        const ratio=window.devicePixelRatio||1;
        canvas.width=Math.round(rect.width*ratio);canvas.height=Math.round(rect.height*ratio);
        ctx.setTransform(ratio,0,0,ratio,0,0);ctx.clearRect(0,0,rect.width,rect.height);
        geometry=donutGeometry(rect.width,rect.height);donut(ctx,rect.width,rect.height,segments,active());
        for(const button of buttons){
            const tech=button.dataset.mixTech;
            button.classList.toggle('highlighted',tech===active());
            button.setAttribute('aria-pressed',String(tech===selected));
        }
    }
    const hit=e=>{const rect=canvas.getBoundingClientRect();return donutHit(segments,geometry,e.clientX-rect.left,e.clientY-rect.top)};
    function showTip(item,e){
        if(!tip||!item){hideTip();return}
        const rect=canvas.getBoundingClientRect();
        tip.innerHTML=`<strong><span class="mix-swatch" style="background:${esc(item.colour)}"></span> ${esc(name(item.technology))}</strong><div>${fmt(item.value/1e6,2)} TWh · ${fmt(item.share*100,1)}%</div>`;
        tip.style.display='block';
        tip.style.left=Math.max(0,Math.min(rect.width-tip.offsetWidth,e.clientX-rect.left+12))+'px';
        tip.style.top=Math.max(0,Math.min(rect.height-tip.offsetHeight,e.clientY-rect.top-38))+'px';
    }
    const move=e=>{const item=hit(e),next=item?.technology||null;canvas.style.cursor=item?'pointer':'default';if(next!==hovered){hovered=next;redraw()}showTip(item,e)};
    const leave=()=>{hovered=null;hideTip();redraw()};
    function toggle(tech){
        selected=selected===tech?null:tech;
        if(status){const item=segments.find(s=>s.technology===selected);status.textContent=item?`${name(item.technology)} selected: ${fmt(item.value/1e6,2)} TWh, ${fmt(item.share*100,1)} percent.`:'Showing total observed generation.'}
        redraw();
    }
    const click=e=>{const item=hit(e);if(item){toggle(item.technology);showTip(item,e)}else{selected=null;hovered=null;focused=null;hideTip();redraw()}};
    canvas.addEventListener('pointermove',move);canvas.addEventListener('pointerleave',leave);canvas.addEventListener('click',click);
    const cleanButtons=[];
    for(const button of buttons){
        const tech=button.dataset.mixTech;
        const onEnter=()=>{hovered=tech;hideTip();redraw()};
        const onLeave=()=>{hovered=null;redraw()};
        const onFocus=()=>{focused=tech;hideTip();redraw()};
        const onBlur=()=>{focused=null;redraw()};
        const onClick=()=>toggle(tech);
        const handlers=[['pointerenter',onEnter],['pointerleave',onLeave],['focus',onFocus],['blur',onBlur],['click',onClick]];
        handlers.forEach(([event,fn])=>button.addEventListener(event,fn));
        cleanButtons.push(()=>handlers.forEach(([event,fn])=>button.removeEventListener(event,fn)));
    }
    const observer=new ResizeObserver(redraw);observer.observe(canvas);redraw();
    disposers.push(()=>{observer.disconnect();canvas.removeEventListener('pointermove',move);canvas.removeEventListener('pointerleave',leave);canvas.removeEventListener('click',click);cleanButtons.forEach(fn=>fn())});
}
function legend(d,el,labels){if(!el)return;el.innerHTML=labels.map(t=>`<span><i class="dot" style="background:${esc(colour(d,t))}"></i>${esc(name(t))}</span>`).join('')}
function lineChart(ctx,w,h,rows,key,value,seriesKey,colors,unit=''){let map=new Map(),labels=new Set();for(const row of rows){let k=String(row[key]).slice(0,10),label=seriesKey?row[seriesKey]:'Benchmark';if(!map.has(k))map.set(k,new Map());map.get(k).set(label,row[value]==null?null:Number(row[value]));labels.add(label)}let dates=[...map.keys()].sort(),ls=[...labels],vals=rows.map(r=>r[value]).filter(v=>v!=null&&Number.isFinite(Number(v))).map(Number);if(!dates.length||!vals.length){ctx.fillStyle='#c1cdcf';ctx.font='14px Arial';ctx.fillText('No observations available.',12,h/2);return[]};let low=Math.min(...vals,0),high=Math.max(...vals,0);if(low===high)high=low+1;let l=55,r=12,t=22,b=25,ph=h-t-b,pw=w-l-r,span=high-low;ctx.font='11px Arial';ctx.textBaseline='middle';for(let i=0;i<=4;i++){let y=t+i*ph/4;ctx.strokeStyle='#91a4ad30';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(l,y);ctx.lineTo(w-r,y);ctx.stroke();ctx.fillStyle='#b9c9cd';ctx.textAlign='right';ctx.fillText(nfmt.format(high-i*span/4),l-7,y)}ctx.textAlign='left';ctx.fillText(unit,0,7);for(const label of ls){ctx.strokeStyle=colors[label]||'#92d0e2';ctx.lineWidth=1.7;ctx.beginPath();let started=false;for(let i=0;i<dates.length;i++){let v=map.get(dates[i]).get(label);if(v==null){started=false;continue}let x=l+(dates.length===1?.5:i/(dates.length-1))*pw,y=t+(high-v)/span*ph;if(!started){ctx.moveTo(x,y);started=true}else ctx.lineTo(x,y)}ctx.stroke()};ctx.textAlign='center';ctx.fillStyle='#b9c9cd';for(let i=0;i<dates.length;i+=Math.max(1,Math.ceil(dates.length/7))){let x=l+(dates.length===1?.5:i/(dates.length-1))*pw;ctx.fillText(plotLabel(dates[i],'Monthly'),x,h-10)}let step=pw/Math.max(1,dates.length-1);return dates.map((k,i)=>({x1:l+i*step-step/2,x2:l+i*step+step/2,label:dateLabel(k),lines:ls.map(t=>`${name(t)}: ${fmt(map.get(k).get(t),2)} ${unit}`)}))}
function qualityTrends(d){const mapping={'Generation':'observed_generation_periods','Market prices':'available_price_periods','Weather':'available_weather_periods','Valuation':'valued_generation_periods'};let by=new Map();for(const r of d.daily){const key=r.settlement_date.slice(0,7)+'-01';if(!by.has(key))by.set(key,{expected:0,Generation:0,'Market prices':0,Weather:0,Valuation:0});let a=by.get(key);a.expected+=r.expected_periods;for(const [label,field] of Object.entries(mapping))a[label]+=r[field]};let out=[];for(const [period,a]of by)for(const label of Object.keys(mapping))out.push({period,technology:label,coverage:a.expected?100*a[label]/a.expected:null});return out}
export default function({parentElement,data,setTriggerValue}){const root=parentElement.querySelector('#gg-root');if(!root||!data)return;const d=data;root.innerHTML=`<main class="shell">${headerMarkup(d)}<div class="page-content page-${({'Overview':'overview','Generation':'generation','Market':'market','Assets':'assets','Data quality':'quality'})[d.page]}">${d.empty?'<div class="empty">No data matches this selection. Choose a different date range or technology.</div>':d.page==='Overview'?overviewMarkup(d):detailMarkup(d)}</div>${footerMarkup(d)}</main>`;root.style.setProperty('--weather-image',d.images.weather?`url("${d.images.weather}")`:'none');root.style.setProperty('--performance-image',d.images.performance?`url("${d.images.performance}")`:'none');const $=id=>root.querySelector('#'+id);const cleanup=[];const action=a=>setTriggerValue('action',a);for(const btn of root.querySelectorAll('[data-page]'))btn.onclick=()=>action({kind:'navigate',page:btn.dataset.page});$('refresh-button').onclick=()=>action({kind:'refresh'});$('export-button').onclick=()=>csvExport(d.page==='Assets'?d.asset_rows:d.daily);$('filter-button').onclick=()=>{const open=$('filters').classList.toggle('open');$('filter-button').setAttribute('aria-expanded',String(open))};$('apply-filters').onclick=()=>{const checked=sel=>[...root.querySelectorAll(sel+':checked')].map(el=>el.value);if(d.page==='Assets'){const statuses=checked('[data-status]'),asset_technologies=checked('[data-asset-tech]');if(!statuses.length||!asset_technologies.length){$('filter-warning').textContent='Select at least one status and technology.';return}action({kind:'filters',statuses,asset_technologies})}else{const technologies=checked('[data-tech]');if(!technologies.length){$('filter-warning').textContent='Select at least one technology.';return}$('filter-warning').textContent='';applyDates(technologies)}};
function applyDates(technologies){
    const start=$('start-date').value,end=$('end-date').value;
    const warning=$('date-warning');
    if(!start||!end||start>end||start<d.range.min||end>d.range.max){
        warning.textContent='Choose a valid date range within available data.';
        return;
    }
    warning.textContent='';
    action({kind:'filters',start,end,technologies});
}
if(d.page!=='Assets')$('apply-dates').onclick=()=>applyDates(d.selected);
let frequency='Monthly';let repaint=null;const bindInterval=()=>{for(const b of root.querySelectorAll('[data-interval]'))b.onclick=()=>{frequency=b.dataset.interval;for(const other of root.querySelectorAll('[data-interval]')){other.classList.toggle('active',other===b);other.setAttribute('aria-pressed',String(other===b))}if(repaint)repaint()}};
if(!d.empty&&d.page==='Overview'){
    const canvas=$('change-chart'),select=$('generation-mode');
    let mode='change';
    // Preserve view preferences across Streamlit filter rerenders; no data stored.
    try{
        const pref=JSON.parse(sessionStorage.getItem('greengrid-generation-view')||'{}');
        if(Object.hasOwn(GENERATION_MODES,pref.mode))mode=pref.mode;
        if(['Daily','Weekly','Monthly'].includes(pref.frequency))frequency=pref.frequency;
    }catch{}
    select.value=mode;
    const saveView=()=>{try{sessionStorage.setItem('greengrid-generation-view',JSON.stringify({mode,frequency}))}catch{}};
    repaint=setupCanvas(canvas,(ctx,w,h)=>{
        const rows=d.generation_analysis[frequency];
        const config=GENERATION_MODES[mode];
        canvas.setAttribute('aria-label',config.label+' ('+config.unit+'), '+frequency.toLowerCase()+' intervals. Hover or tap to inspect.');
        $('change-note').textContent=config.note;
        return generationChart(ctx,w,h,rows,mode,frequency);
    },cleanup);
    select.onchange=e=>{mode=e.target.value;saveView();repaint()};
    setupDonut(root,d,cleanup);
    bindInterval();
    for(const button of root.querySelectorAll('[data-interval]')){
        const chosen=button.dataset.interval===frequency;
        button.classList.toggle('active',chosen);button.setAttribute('aria-pressed',String(chosen));
        const handler=button.onclick;
        button.onclick=()=>{handler();saveView()};
    }
}
if(!d.empty&&d.page==='Generation'){legend(d,$('gen-legend'),d.selected);legend(d,$('weather-legend'),d.selected);repaint=setupCanvas($('detail-gen'),(ctx,w,h)=>lineChart(ctx,w,h,d.periods[frequency],'period','generation_gwh','technology',d.colours,'GWh'),cleanup);bindInterval();const units={'average_wind_speed_ms':'m/s','average_radiation_wm2':'W/m²','average_temperature_c':'°C','average_cloud_cover_pct':'%'};let weather=$('weather-select').value;const redraw=setupCanvas($('detail-weather'),(ctx,w,h)=>lineChart(ctx,w,h,d.daily,'settlement_date',weather,'technology',d.colours,units[weather]),cleanup);$('weather-select').onchange=e=>{weather=e.target.value;redraw()}}
if(!d.empty&&d.page==='Market'){setupCanvas($('detail-price'),(ctx,w,h)=>lineChart(ctx,w,h,d.benchmark,'settlement_date','average_market_price_gbp_mwh',null,{},'£/MWh'),cleanup);setupCanvas($('detail-capture'),(ctx,w,h)=>lineChart(ctx,w,h,d.periods.Monthly,'period','capture_price','technology',d.colours,'£/MWh'),cleanup);setupCanvas($('detail-value'),(ctx,w,h)=>lineChart(ctx,w,h,d.periods.Monthly,'period','market_value_million','technology',d.colours,'£m'),cleanup);legend(d,$('capture-legend'),d.selected);legend(d,$('value-legend'),d.selected)}
if(!d.empty&&d.page==='Data quality'){const colors={'Generation':'#b5e783','Market prices':'#92d5e4','Weather':'#afa0d8','Valuation':'#f0c99c'};const source=qualityTrends(d);setupCanvas($('detail-quality'),(ctx,w,h)=>lineChart(ctx,w,h,source,'period','coverage','technology',colors,'%'),cleanup);legend({colours:colors},$('quality-legend'),Object.keys(colors))}
return ()=>{for(const stop of cleanup)stop()};}
