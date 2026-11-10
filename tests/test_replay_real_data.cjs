// Real recording fixtures, exercised locally without browser/network access.
const fs=require('node:fs'),path=require('node:path'),vm=require('node:vm'),assert=require('node:assert/strict');
const {performance}=require('node:perf_hooks');
const root=path.join(__dirname,'..'),html=fs.readFileSync(path.join(root,'public/sqlite-replay.html'),'utf8');
const embedded=JSON.parse(html.match(/<script id="initial-data"[^>]*>([\s\S]*?)<\/script>/)[1]);
const elements=new Map();
function element(){return {value:'',checked:false,children:[],textContent:'',style:{setProperty(){}},append(...v){this.children.push(...v)},replaceChildren(...v){this.children=v},setAttribute(){}};}
const document={getElementById(id){if(!elements.has(id))elements.set(id,element());return elements.get(id)},createElement:element,addEventListener(){},activeElement:null};
document.getElementById('initial-data').textContent=JSON.stringify(embedded);
document.getElementById('depth').value='10';document.getElementById('mode').value='time';
let virtualNow=0,nextId=0;const frames=new Map();
const context=vm.createContext({document,console,Intl,Date,Map,Set,Number,BigInt,JSON,Math,String,Object,Array,Error,TextDecoder,AbortController,
  performance:{now:()=>virtualNow},requestAnimationFrame(fn){frames.set(++nextId,fn);return nextId},cancelAnimationFrame(id){frames.delete(id)},
  setTimeout(){return 0},clearTimeout(){},fetch:async()=>({ok:true,json:async()=>({archives:[],errors:[]})})});
vm.runInContext(html.match(/<script>\s*([\s\S]*?)<\/script>/)[1],context);
function run(code){return vm.runInContext(code,context)}
function advance(ms){virtualNow+=ms;const callbacks=[...frames.values()];frames.clear();for(const fn of callbacks)fn(virtualNow)}
const fixtures=[embedded,{...JSON.parse(fs.readFileSync(path.join(root,'player_exports/AMD_5min/book.json'),'utf8')),trades:JSON.parse(fs.readFileSync(path.join(root,'player_exports/AMD_5min/trades.json'),'utf8')).trades}];
const report={kind:'Local simulated playback; not browser FPS or memory measurements',datasets:[]};
(async()=>{
  for(const fixture of fixtures){
    context.fixture=fixture;const entry={symbol:fixture.symbol,events:fixture.events.length,trades:fixture.trades.length,speeds:[]};
    console.log('Testing '+fixture.symbol+' ('+fixture.events.length+' L2 / '+fixture.trades.length+' trades)');
    const normalizeStarted=performance.now(),full=run('normalize(fixture)');
    entry.normalizeMs=Math.round(performance.now()-normalizeStarted);
    const uniqueLevels=new Set();entry.levelReferences=0;
    for(const snap of full.snapshots)for(const side of ['bids','asks'])for(const level of snap[side]){entry.levelReferences++;uniqueLevels.add(level);}
    entry.uniqueLevels=uniqueLevels.size;
    // A five-minute window ending at the most active event timestamp.
    let best=0,left=0;for(let i=0;i<full.timeline.length;i++){while(full.timeline[i].ts_ms-full.timeline[left].ts_ms>300000)left++;if(i-left>best){best=i-left;entry.windowEnd=full.timeline[i].ts_ms;}}
    const end=entry.windowEnd||full.timeline.at(-1).ts_ms,start=Math.max(full.timeline[0].ts_ms,end-300000);
    context.sample={symbol:full.symbol,partial:full.partial,snapshots:[{...full.snapshots[Math.max(0,full.snapshots.findLastIndex(s=>s.ts_ms<=start))],ts_ms:start},...full.snapshots.filter(s=>s.ts_ms>start&&s.ts_ms<=end)],trades:full.trades.filter(t=>t.ts_ms>=start&&t.ts_ms<=end)};
    for(const speed of [1,10,100]){
      virtualNow=0;frames.clear();const began=performance.now();
      run(`streamState=null;load(sample);$('speed').value='${speed}';playing=true;schedule()`);
      let ticks=0;while(run('playing')&&ticks<20000){advance(1000/60);ticks++;}
      assert.equal(run('playing'),false,'playback did not finish');
      assert.equal(run('index'),run('data.timeline.length-1'));
      assert.equal(run('clock'),run('data.timeline.at(-1).ts_ms'));
      assert.equal(run('data.cumulative[data.timeline[index].tradeEnd]'),run('data.trades.reduce((s,t)=>s+t.size,0)'));
      entry.speeds.push({speed,ticks,executionMs:Math.round(performance.now()-began)});console.log('  '+speed+'x passed');
      run('go(0);toggle()');advance(50);run('toggle()');const paused=run('clock');advance(1000);assert.equal(run('clock'),paused,'pause advanced the clock');
    }
    // Build a local package from original recording events, preserving their order and values.
    const ns=e=>e.received_ns!==undefined?BigInt(e.received_ns):e.recv_ts_ms!==undefined?BigInt(e.recv_ts_ms)*1000000n:(()=>{const [a,b='']=String(e.recv??e.ts).split('.');return BigInt(a)*1000000000n+BigInt((b+'000000000').slice(0,9))})();
    const ordered=[...fixture.events.map(e=>({...e,feed:'l2',received_ns:String(ns(e))})),...fixture.trades.map(t=>({...t,feed:'tos',received_ns:String(t.ts_ms!==undefined?BigInt(t.ts_ms)*1000000n:ns(t))}))].sort((a,b)=>BigInt(a.received_ns)<BigInt(b.received_ns)?-1:BigInt(a.received_ns)>BigInt(b.received_ns)?1:0);
    const book=new Map(),docs=[],chunks=[];
    for(let i=0;i<ordered.length;i+=40){
      const events=ordered.slice(i,i+40),position=docs.length;
      const doc={symbol:fixture.symbol,session_id:'fixture',start_ns:events[0].received_ns,last_ns:events.at(-1).received_ns,initial_book:[...book.values()],ordered_events:events};
      docs.push(doc);chunks.push({file:'chunk_'+position+'.json',session_id:'fixture',start_ns:doc.start_ns,last_ns:doc.last_ns});
      for(const e of events)if(e.feed==='l2'){const key=JSON.stringify([e.side,Number(e.price),e.mmid||'']);if(Number(e.volume)===0)book.delete(key);else book.set(key,{side:e.side,price:Number(e.price),volume:Number(e.volume),mmid:e.mmid||''});}
    }
    const manifest={schema_version:1,symbol:fixture.symbol,chunks};
    context.files=docs.map((d,i)=>({name:chunks[i].file,text:async()=>JSON.stringify(d)})).concat({name:'manifest.json',text:async()=>JSON.stringify(manifest)});
    await run('openPackage(files)');
    context.reference=run('normalize(fixture)');
    const targets=[0,.2,.5,.8,1].map(f=>Math.floor(Number(BigInt(ordered[0].received_ns)/1000000n)+(Number(BigInt(ordered.at(-1).received_ns)/1000000n)-Number(BigInt(ordered[0].received_ns)/1000000n))*f));
    for(const target of targets){
      // Independent event reducer: verify snapshots against the actual source records,
      // rather than only comparing two paths through the player normalizer.
      const expectedBook=new Map(),seqs=new Map();let expectedVolume=0;
      for(const e of ordered){
        if(Number(BigInt(e.received_ns)/1000000n)>target)break;
        if(e.feed==='tos'){expectedVolume+=Number(e.size);continue;}
        const key=JSON.stringify([e.side,Number(e.price),e.mmid||'']),seq=BigInt(e.event_seq??e.seq??0);
        if(seq>0n&&seq<=(seqs.get(key)??-1n))continue;
        if(seq>0n)seqs.set(key,seq);
        if(Number(e.volume)===0)expectedBook.delete(key);else expectedBook.set(key,{side:e.side,price:Number(e.price),mmid:e.mmid||'',size:Number(e.volume)});
      }
      const canonical=levels=>levels.map(([price,size,mm])=>[price,size,Object.entries(mm).sort((a,b)=>a[0].localeCompare(b[0]))]);
      for(const [side,code] of [['bids','B'],['asks','A']]){
        const levels=new Map();for(const q of expectedBook.values())if(q.side===code){if(!levels.has(q.price))levels.set(q.price,{});levels.get(q.price)[q.mmid]=q.size;}
        const expected=[...levels].map(([price,mm])=>[price,Object.values(mm).reduce((a,b)=>a+b,0),mm]).sort((a,b)=>code==='B'?b[0]-a[0]:a[0]-b[0]);
        context.target=target;
        assert.deepEqual(canonical(JSON.parse(run('JSON.stringify(reference.timeline[asOfFrame(reference.timeline,target)].'+side+')'))),canonical(expected),'independent source reducer mismatch');
      }
      context.target=target;await run('seekPackage(target)');
      assert.equal(run('streamState.volume+data.cumulative[data.timeline[index].tradeEnd]'),expectedVolume,'independent trade volume mismatch');
      assert.equal(run('JSON.stringify(data.timeline[index].bids)'),run('JSON.stringify(reference.timeline[asOfFrame(reference.timeline,target)].bids)'),`bid mismatch at ${target}`);
      assert.equal(run('JSON.stringify(data.timeline[index].asks)'),run('JSON.stringify(reference.timeline[asOfFrame(reference.timeline,target)].asks)'),`ask mismatch at ${target}`);
      assert.equal(run('streamState.volume+data.cumulative[data.timeline[index].tradeEnd]'),run('reference.cumulative[reference.timeline[asOfFrame(reference.timeline,target)].tradeEnd]'),`volume mismatch at ${target}`);
    }
    entry.packageChunks=chunks.length;entry.verifiedTargets=targets.length;report.datasets.push(entry);
  }
  console.log(JSON.stringify(report,null,2));
})().catch(error=>{console.error(error);process.exitCode=1});
