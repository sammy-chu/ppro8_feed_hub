const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const html = fs.readFileSync(path.join(__dirname, '../public/sqlite-replay.html'), 'utf8');
const core = html.split('/* CORE_BEGIN */')[1].split('/* CORE_END */')[0];
vm.runInThisContext(core);
const ts = Date.parse('2026-10-26T08:00:00+08:00');
assert.equal(l1Timestamp('26/10/2026 08:00:00.123456+08'), ts + 123);
assert.equal(l1Timestamp('2026-10-26T08:00:00.123456+08:00'), ts + 123);
assert.ok(Number.isNaN(l1Timestamp('2026-10-26 08:00:00')));
const rows = normalizeL1([
  {symbol:'ASST.BL', quote_ts:'26/10/2026 08:00:01+08', bid:27.8, ask:27.9},
  {symbol:'ASST.BL', quote_ts:'26/10/2026 08:00:00+08', bid:27.75, ask:27.8},
  {symbol:'ASST.BL', quote_ts:'26/10/2026 08:00:02+08', bid:null, ask:null},
]);
assert.equal(l1AsOf(rows, 'ASST.BL', ts - 1), null);
assert.equal(l1AsOf(rows, 'OTHER', ts), null);
assert.equal(l1AsOf(rows, 'ASST.BL', ts + 86400000), null);
assert.equal(l1AsOf([], 'ASST.BL', ts), null);
assert.equal(l1AsOf(rows, 'ASST.BL', ts + 999).bid, 27.75);
assert.equal(l1AsOf(rows, 'ASST.BL', ts + 1000).bid, 27.8);
const quote = {bid:192.01, ask:192.70};
for (const p of [192.05,192.67,192.70,192.89]) assert.equal(l1Outside('bids',p,quote),true);
for (const p of [191.46,192.01]) assert.equal(l1Outside('bids',p,quote),false);
for (const p of [191.9,192.01,192.52,192.63]) assert.equal(l1Outside('asks',p,quote),true);
for (const p of [192.70,193]) assert.equal(l1Outside('asks',p,quote),false);
assert.equal(l1Outside('bids',28,l1AsOf(rows,'ASST.BL',ts+2000)),false);
assert.equal(l1Outside('bids',28,{bid:NaN,ask:29}),false);
assert.equal(l1Outside('asks',28,{bid:NaN,ask:29}),true);
assert.equal(l1Outside('asks',28,{bid:27,ask:0}),false);
assert.equal(l1Outside('bids',28,null),false);
assert.throws(()=>normalizeL1([]));
console.log('L1 timestamp, matching, no future/day leakage, unavailable quotes and side-specific gray boundaries passed');
const sharing=rawData({events:[
  {recv_ts_ms:ts,side:'B',price:10,volume:5,mmid:'X'},
  {recv_ts_ms:ts+1,side:'A',price:11,volume:8,mmid:'Y'},
  {recv_ts_ms:ts+2,side:'B',price:10,volume:9,mmid:'X'}]});
assert.equal(sharing.snapshots[0].bids,sharing.snapshots[1].bids);
assert.equal(sharing.snapshots[0].bids[0][2].X,5,'historical quote mutated');
assert.equal(sharing.snapshots[2].bids[0][2].X,9);
const normalizedSharing=normalize(sharing);
assert.equal(normalizedSharing.snapshots[0].bids,normalizedSharing.snapshots[1].bids);
console.log('Unchanged price sharing and historical snapshot immutability passed');


// Exercise the actual page render and settings handler without a browser runtime.
const elements = new Map();
function element(){return {value:'',checked:false,children:[],textContent:'',style:{setProperty(){}},
  append(...items){this.children.push(...items)},replaceChildren(...items){this.children=items},setAttribute(){}};}
const document = {getElementById(id){if(!elements.has(id))elements.set(id,element());return elements.get(id)},
  createElement:element,addEventListener(){},activeElement:null};
document.getElementById('initial-data').textContent=html.match(/<script id="initial-data"[^>]*>([\s\S]*?)<\/script>/)[1];
document.getElementById('depth').value='1';
const context=vm.createContext({document,console,Intl,Date,Map,Number,BigInt,JSON,Math,String,Object,Array,Error,
  TextDecoder,AbortController,setTimeout(){return 0},clearTimeout(){},performance:{now:()=>0},requestAnimationFrame(){return 1},cancelAnimationFrame(){},fetch:async()=>({ok:true,json:async()=>({archives:[],errors:[]})})});
vm.runInContext(html.match(/<script>\s*([\s\S]*?)<\/script>/)[1],context);
vm.runInContext(`
  const ts=l1Timestamp('26/10/2026 08:00:00+08');
  load({symbol:'ASST.BL',partial:true,snapshots:[{ts_ms:ts,
    bids:[[192.89,5,{MOON:5}],[192.01,10,{BLUE:10}]],
    asks:[[192.52,5,{BRUC:5}],[192.70,10,{BLUE:10}]]}],trades:[]});
  data.l1=[{symbol:'ASST.BL',ts_ms:ts,bid:192.01,ask:192.70},
    {symbol:'ASST.BL',ts_ms:ts+1000,bid:193,ask:192}];l1ActiveKey='';render();
`,context);
const setting=elements.get('hideL1Outside');
assert.equal(elements.get('bestBid').textContent,'192.89');
setting.checked=true;setting.onchange();
assert.equal(elements.get('bestBid').textContent,'192.01');
assert.equal(elements.get('bestAsk').textContent,'192.70');
assert.equal(elements.get('bids').children[0].children[1].textContent,'192.01');
assert.match(elements.get('bidCount').textContent,/已隐藏 1 档/);
vm.runInContext('clock+=1000;renderClock()',context);
assert.equal(elements.get('bestBid').textContent,'192.89');
vm.runInContext('clock-=1000;renderClock()',context);
assert.equal(elements.get('bestBid').textContent,'192.01');
setting.checked=false;setting.onchange();
assert.equal(elements.get('bestBid').textContent,'192.89');
setting.checked=true;vm.runInContext('data.l1=[];render()',context);
assert.equal(elements.get('bestBid').textContent,'192.89');
console.log('Hide setting, filtering before depth, quote cards, L1 clock changes and missing L1 passed');

(async()=>{
  await vm.runInContext(`(async()=>{
    const base=Date.parse('2026-10-26T00:00:00Z');streamState=null;
    load({symbol:'TEST',partial:false,events:[{recv_ts_ms:base,side:'B',price:10,volume:5,mmid:'X'}]});
    if(data.partial)throw Error('complete book flag lost');
    data.l1=[{symbol:'TEST',ts_ms:base,bid:9,ask:11}];
    $('hideL1Outside').checked=true;$('l1MaxAge').value='5000';clock=base+5001;render();
    if(usableL1()!==null||$('bestBid').textContent!=='10.00')throw Error('stale quote still filters');
    $('l1MaxAge').value='0';render();
    if(!usableL1()||$('bestBid').textContent!=='—')throw Error('unlimited quote lifetime');
    let resolve;const pending=new Promise(r=>resolve=r);
    streamState={start:base-1000,end:base+10000,cursor:base+1,signal:{aborted:false},pending};
    if(globalStart()!==base-1000||globalEnd()!==base+9999)throw Error('global bounds');
    const advancing=advanceChunk();if(!buffering)throw Error('missing buffering state');
    toggle();resolve({value:{}});await advancing;
    if(playing||buffering)throw Error('pause overridden by pending chunk');
    streamState=null;
  })()`,context);
  console.log('Complete book, stale L1 settings, global bounds and pause during buffering passed');
  context.packageDoc={symbol:'ASST.BL',session_id:'test',start_ns:String(BigInt(ts)*1000000n),
    last_ns:String(BigInt(ts+1000)*1000000n),initial_book:[{side:'B',price:192.89,volume:5,mmid:'MOON'}],
    initial_l1:{symbol:'ASST.BL',bid:192.01,ask:192.70},ordered_events:[
      {feed:'l1',symbol:'ASST.BL',received_ns:String(BigInt(ts+1000)*1000000n),bid:193},
    ]};
  await vm.runInContext(`(async()=>{
    const state={symbol:'ASST.BL',manifest:{chunks:[{file:'chunk_00000.json',session_id:'test'}]},
      files:new Map([['chunk_00000.json',{text:async()=>JSON.stringify(packageDoc)}]]),signal:{aborted:false}};
    const chunk=await readPackageChunk(state,0);load(chunk.doc);
    if(currentL1().bid!==192.01)throw Error('initial L1');
    if(data.timeline.length!==2)throw Error('L1-only update missing from timeline');
    clock+=1000;index=asOfFrame(data.timeline,clock);render();
    if(currentL1().bid!==193||currentL1().ask!==192.70)throw Error('partial L1 update');
  })()`,context);
  console.log('Package L1 seed, partial update, L1-only timeline and no TOS/L2 events passed');
  await vm.runInContext(`(async()=>{
    streamState=null;$('hideL1Outside').checked=false;$('depth').value='10';
    const base=Date.parse('2026-10-26T00:00:00Z');
    load({symbol:'TEST',snapshots:[
      {ts_ms:base,bids:[[10,10,{X:10}],[9,5,{Y:5}]],asks:[]},
      {ts_ms:base+1,bids:[[10,20,{X:20}]],asks:[]},
      {ts_ms:base+2,bids:[[10,25,{X:25}]],asks:[]}],trades:[]});
    const firstRow=$('bids').children[0],emptyTape=$('tape').children[0];
    index=2;clock=base+2;render();
    if($('bids').children[0]!==firstRow)throw Error('quote row replaced');
    if(!firstRow.children[2].textContent.includes('+15'))throw Error('skipped-frame delta lost');
    if(!$('bids').children.some(r=>r.children[2]?.textContent.includes('撤单')))throw Error('cancellation missing');
    if($('tape').children[0]!==emptyTape)throw Error('unchanged tape replaced');
    const realNow=Date.now;
    try{Date.now=()=>realNow()+1000;renderSide('bids');
      if($('bids').children.some(r=>r.className.includes('delta-')))throw Error('highlights did not expire');
    }finally{Date.now=realNow;}
    go(0);if($('bids').children.some(r=>r.className.includes('delta-')))throw Error('seek generated false changes');
    go(1);if(!$('bids').children[0].children[2].textContent.includes('+10'))throw Error('step delta missing');
    const ns=BigInt(base)*1000000n;
    const event=(offset,size)=>({feed:'l2',side:'B',price:10,volume:size,mmid:'X',recv_ts_ms:base+Math.floor(offset/1000000),received_ns:String(ns+BigInt(offset)),event_seq:String(offset+1)});
    const trade=(offset,size)=>({feed:'tos',ts_ms:base+Math.floor(offset/1000000),price:10,size,received_ns:String(ns+BigInt(offset))});
    const docs=[
      {symbol:'TEST',session_id:'S',start_ns:String(ns),last_ns:String(ns+99n),initial_book:[],ordered_events:[event(0,10),trade(99,2)]},
      {symbol:'TEST',session_id:'S',start_ns:String(ns+100n),last_ns:String(ns+199n),initial_book:[{side:'B',price:10,volume:10,mmid:'X'}],ordered_events:[event(100,20),trade(199,3)]},
      {symbol:'TEST',session_id:'S',start_ns:String(ns+1000000000n),last_ns:String(ns+1000000001n),initial_book:[{side:'B',price:10,volume:20,mmid:'X'}],ordered_events:[event(1000000000,30),trade(1000000001,5)]}
    ];
    const chunks=docs.map((d,i)=>({file:'chunk_'+i+'.json',session_id:'S',start_ns:d.start_ns,last_ns:d.last_ns}));
    const files=docs.map((d,i)=>({name:chunks[i].file,text:async()=>JSON.stringify(d)}));
    files.push({name:'manifest.json',text:async()=>JSON.stringify({schema_version:1,symbol:'TEST',chunks})});
    await openPackage(files);
    const state=streamState;
    if(state.cursor!==2||data.timeline[index].bids[0][1]!==20||data.cumulative.at(-1)!==5)throw Error('same-ms boundary not coalesced');
    await seekPackage(base);
    if(data.timeline[index].bids[0][1]!==20||state.volume+data.cumulative[data.timeline[index].tradeEnd]!==5)throw Error('same-ms seek mismatch');
    await advanceChunk();pause();
    const sequential=JSON.stringify([data.timeline[index].bids,state.volume+data.cumulative[data.timeline[index].tradeEnd]]);
    await seekPackage(base+1000);
    const sought=JSON.stringify([data.timeline[index].bids,state.volume+data.cumulative[data.timeline[index].tradeEnd]]);
    if(sequential!==sought)throw Error('sequential/seek book or volume mismatch');
    streamState=null;
  })()`,context);
  console.log('Skipped frames, cancellations, row reuse, seek reset and same-ms cross-chunk sequential/seek parity passed');

})().catch(error=>{console.error(error);process.exitCode=1;});
