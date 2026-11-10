const fs=require('fs'),path=require('path'),{DatabaseSync}=require('node:sqlite');
const day='2026-11-06',base='market_archive/BL',out='reports/first_l2_2026-11-06';
const stocks=new Map(),sources=[];
for(const name of fs.readdirSync(`${base}/${day}`).filter(n=>n.startsWith('coverage_')&&n.endsWith('.json'))){
  const data=JSON.parse(fs.readFileSync(`${base}/${day}/${name}`,'utf8'));
  for(const symbol of Object.keys(data.symbols))stocks.set(symbol,{symbol,count:0,first:null,last:null,sessions:[]});
}
for(const name of fs.readdirSync(`${base}/ipc_sessions`).filter(n=>n.endsWith('.sqlite3'))){
  const filename=path.resolve(base,'ipc_sessions',name),db=new DatabaseSync(filename,{readOnly:true});
  try{
    const stmt=db.prepare("SELECT symbol,count,first_ns,last_ns FROM coverage WHERE day=? AND feed='l2' AND count>0");stmt.setReadBigInts(true);
    const rows=stmt.all(day);if(rows.length)sources.push(filename);
    for(const row of rows){
      const r=stocks.get(row.symbol)||{symbol:row.symbol,count:0,first:null,last:null,sessions:[]};
      r.count+=Number(row.count);r.sessions.push(name);
      if(r.first===null||row.first_ns<r.first){r.first=row.first_ns;r.firstSource=name;}
      if(r.last===null||row.last_ns>r.last)r.last=row.last_ns;
      stocks.set(row.symbol,r);
    }
  }finally{db.close();}
}
const fmt=n=>n===null?'':new Date(Number(n/1000000n)+28800000).toISOString().slice(0,23).replace('T',' ');
const rows=[...stocks.values()].sort((a,b)=>a.first===null?(b.first===null?a.symbol.localeCompare(b.symbol):1):b.first===null?-1:a.first<b.first?-1:a.first>b.first?1:a.symbol.localeCompare(b.symbol)).map(r=>({...r,first_ns:r.first?.toString()||null,last_ns:r.last?.toString()||null,first:fmt(r.first),last:fmt(r.last)}));
const received=rows.filter(r=>r.count),hours={};for(const r of received){const h=r.first.slice(11,13);hours[h]=(hours[h]||0)+1;}
const report={date:day,timezone:'+08:00',basis:'SQLite coverage: L2 received_ns, earliest across BL sessions; configured universe from coverage JSON',sources,total:rows.length,received:received.length,noData:rows.length-received.length,hours,rows};
fs.mkdirSync(out,{recursive:true});fs.writeFileSync(`${out}/first_l2.json`,JSON.stringify(report,null,2));
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const html=`<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>2026-11-06 各股票首条盘口时间</title><style>body{font:15px system-ui;margin:30px;color:#173047}h1{font-size:25px}input{padding:10px;width:320px}table{border-collapse:collapse;width:100%;margin-top:15px}th,td{text-align:left;padding:8px;border-bottom:1px solid #ddd}th{position:sticky;top:0;background:#eaf0f5}small{color:#526779}</style><h1>2026-11-06 各股票首条 L2 盘口时间</h1><p>北京时间 · BL 市场 · 配置股票 ${report.total} 只，收到盘口 ${report.received} 只，未记录盘口 ${report.noData} 只。</p><p>按三个有数据的 SQLite 会话覆盖统计合并，取每只股票当日最早接收时间；有记录的按时间排序，无记录的列在末尾。时间显示至毫秒，JSON 保留纳秒。</p><p><small>首条记录不能直接证明订阅完成时间；数量为已存储事件，不代表上游没有丢失。</small></p><input id="search" placeholder="搜索股票，例如 SOXL 或 NVDA"><label><input id="only" type="checkbox" style="width:auto">仅显示有盘口的股票</label><span id="shown"></span><table><thead><tr><th>股票</th><th>首次盘口（北京时间）</th><th>最后盘口（北京时间）</th><th>L2 条数</th><th>首次记录来源</th></tr></thead><tbody>${rows.map(r=>`<tr data-symbol="${esc(r.symbol)}" data-count="${r.count}"><td>${esc(r.symbol)}</td><td>${r.first||'无盘口记录'}</td><td>${r.last}</td><td>${r.count}</td><td>${esc(r.firstSource||'')}</td></tr>`).join('')}</tbody></table><script>const rows=[...document.querySelectorAll('tbody tr')];function filter(){const q=document.querySelector('#search').value.toUpperCase(),only=document.querySelector('#only').checked;let n=0;for(const r of rows){r.hidden=!r.dataset.symbol.includes(q)||(only&&r.dataset.count==='0');if(!r.hidden)n++;}document.querySelector('#shown').textContent=' 显示 '+n+' 只';}document.querySelector('#search').oninput=filter;document.querySelector('#only').onchange=filter;filter();</script></html>`;
fs.writeFileSync(`${out}/first_l2.html`,html);
console.log(JSON.stringify({...report,rows:undefined,earliest:received.slice(0,5),latest:received.slice(-5),selected:rows.filter(r=>['AAPL.BL','AMD.BL','CSCO.BL','NVDA.BL','SOXL.BL','SOXS.BL','SPY.BL','TSLA.BL','TQQQ.BL'].includes(r.symbol))},null,2));
