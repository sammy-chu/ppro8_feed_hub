const fs=require('fs'),vm=require('vm'),assert=require('assert');
const html=fs.readFileSync('public/sqlite-replay.html','utf8');
const scripts=[...html.matchAll(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/g)].map(x=>x[1]);
new vm.Script(scripts.at(-1));
const core=html.slice(html.indexOf('function recvMs'),html.indexOf('/* CORE_END */'));
const streaming=html.slice(html.indexOf('// Only the current normalized'),html.indexOf('async function loadRange'));
const ctx={URLSearchParams,AbortController,console};vm.createContext(ctx);
vm.runInContext(core+`\nlet data;const elements={};const $=id=>elements[id]??={};const time=x=>String(x);let playing=false;function renderClock(){}function render(){}let clock=0,index=0;function pause(){}function schedule(){}function pickerStatus(){}function load(doc){data=normalize(doc);} `+streaming,ctx);
vm.runInContext(`
const event=(ns,seq,volume)=>({received_ns:String(ns),event_seq:String(seq),recv_ts_ms:ns/1e6,side:'A',price:10,volume,mmid:'X'});
let requests=[];
fetch=async url=>{const p=new URLSearchParams(url.split('?')[1]);requests.push(p);return {ok:true,status:200,json:async()=>({symbol:'X',start_ns:String(BigInt(Date.parse(p.get('start')))*1000000n),initial_book:[],events:[],trades:[]})};};
(async()=>{
const state={archive:'a',symbol:'X',cursor:0,end:120000,volume:0,signal:new AbortController().signal};streamState=state;
installChunk(state,{from:0,end:60000,doc:{symbol:'X',start_ns:'0',initial_book:[],events:[event(1000000,1,5)],trades:[{ts_ms:1000,price:10,size:7}]}});
if(data.timeline.at(-1).ts_ms!==59999)throw Error('tail boundary');
await advanceChunk();
if(state.volume!==7||state.cursor!==120000)throw Error('carry totals');
if(data.timeline[0].asks[0][1]!==5)throw Error('carry book');
if(requests[0].get('initial')!=='skip')throw Error('continuation must skip history');
if(requests[0].get('start')!==new Date(60000).toISOString())throw Error('boundary');
console.log('PASS: script syntax, empty seed, prefetch boundary, book continuity, volume carry, bounded current chunk');
})().catch(e=>{console.error(e);process.exitCode=1;});
`,ctx);
