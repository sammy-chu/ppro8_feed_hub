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

// Exercise the actual page render and settings handler without a browser runtime.
const elements = new Map();
function element(){return {value:'',checked:false,children:[],textContent:'',style:{setProperty(){}},
  append(...items){this.children.push(...items)},replaceChildren(...items){this.children=items},setAttribute(){}};}
const document = {getElementById(id){if(!elements.has(id))elements.set(id,element());return elements.get(id)},
  createElement:element,addEventListener(){},activeElement:null};
document.getElementById('initial-data').textContent=html.match(/<script id="initial-data"[^>]*>([\s\S]*?)<\/script>/)[1];
document.getElementById('depth').value='1';
const context=vm.createContext({document,console,Intl,Date,Map,Number,BigInt,JSON,Math,String,Object,Array,Error,
  TextDecoder,AbortController,cancelAnimationFrame(){},fetch:async()=>({ok:true,json:async()=>({archives:[],errors:[]})})});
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
})().catch(error=>{console.error(error);process.exitCode=1;});
