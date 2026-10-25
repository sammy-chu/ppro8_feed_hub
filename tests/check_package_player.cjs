const fs=require('fs'),vm=require('vm'),assert=require('assert'),path=require('path');
const html=fs.readFileSync('public/sqlite-replay.html','utf8');
const core=html.slice(html.indexOf('function recvMs'),html.indexOf('/* CORE_END */'));
const streaming=html.slice(html.indexOf('// Only the current normalized'),html.indexOf('async function loadRange'));
const ctx={console,AbortController,URLSearchParams};vm.createContext(ctx);
vm.runInContext(core+`\nlet data,loadAbort,loadSeq=0,playing=false;const elements={};const $=id=>elements[id]??={};const time=String;function renderClock(){}function render(){}let clock=0,index=0;function pause(){}function schedule(){}function pickerStatus(){}function load(doc){data=normalize(doc);}`+streaming,ctx);
const q={side:'A',price:10,volume:3,mmid:'X'};
const documents={
'manifest.json':{schema_version:1,symbol:'X',date:'2026-10-23',chunks:[{file:'chunk_00000.json',session_id:'a',start_ns:'0',last_ns:'1000000'},{file:'chunk_00001.json',session_id:'b',start_ns:'2000000',last_ns:'3000000'}]},
'chunk_00000.json':{symbol:'X',session_id:'a',start_ns:'0',last_ns:'1000000',initial_book:[q],ordered_events:[{feed:'tos',ts_ms:1,price:10,size:7}]},
'chunk_00001.json':{symbol:'X',session_id:'b',start_ns:'2000000',last_ns:'3000000',initial_book:[],ordered_events:[{feed:'tos',ts_ms:3,price:11,size:2}]}};
ctx.files=Object.entries(documents).map(([name,doc])=>({name,text:async()=>JSON.stringify(doc)}));
vm.runInContext(`(async()=>{await openPackage(files);if(!streamState?.package)throw Error('package not loaded');await advanceChunk();if(data.timeline[0].asks.length!==0)throw Error('session reset lost');if(streamState.history.length!==1||streamState.history[0].size!==7)throw Error('previous tape absent');if(recentTrades(data,0,streamState.history)[0].size!==7)throw Error('history at chunk start');if(streamState.volume!==7||data.cumulative.at(-1)!==2)throw Error('totals');await seekPackage(0);if(streamState.volume!==0||data.timeline[0].asks.length!==1)throw Error('backward seek');await seekPackage(3);if(streamState.volume!==7)throw Error('seek prefix total');console.log('PASS: global seek, folder package, prefetch, session reset, cumulative volume');})().catch(e=>{console.error(e);process.exitCode=1;});`,ctx);
