#!/usr/bin/env node
const fs=require('fs'), vm=require('vm'), path=require('path');
const code=fs.readFileSync(path.join(__dirname,'app.js'),'utf8');
let timerFn=null;
let timerId=0;
let fakeNow=1000000;
const activeTimers=new Set();
const FakeDate={now(){return fakeNow;}};
const elements={playButton:{id:'playButton',textContent:'Play replay',value:'',checked:false,addEventListener(){}}};
function makeEl(id){ return {id, textContent:'', value:'', checked:false, style:{}, dataset:{}, children:[], className:'', classList:{add(){},remove(){},contains(){return false;}}, addEventListener(){}, appendChild(ch){this.children.push(ch);return ch;}, querySelector(){return makeCanvas();}, querySelectorAll(){return[];}, getBoundingClientRect(){return {width:800,height:200};}, getContext(){return makeCtx();}, set innerHTML(v){this._html=String(v);this.children=[];}, get innerHTML(){return this._html||'';} }; }
function makeCanvas(){ return {style:{}, width:0, height:0, getBoundingClientRect(){return {width:800,height:200};}, getContext(){return makeCtx();}, addEventListener(){}}; }
function makeCtx(){ return {setTransform(){}, clearRect(){}, fillRect(){}, strokeRect(){}, beginPath(){}, moveTo(){}, lineTo(){}, stroke(){}, fill(){}, fillText(){}, save(){}, restore(){}, translate(){}, rotate(){}, setLineDash(){}, measureText(s){return {width:String(s).length*6};}, arc(){}, closePath(){}, rect(){}, clip(){}, set fillStyle(v){}, set strokeStyle(v){}, set lineWidth(v){}, set font(v){}, set textAlign(v){}, set textBaseline(v){}, globalAlpha:1}; }
const ctx={
  console, Math, Float32Array, Int32Array, Array, Object, Number, String, RegExp, Date:FakeDate, parseInt, parseFloat, isFinite,
  setInterval(fn,ms){timerFn=fn; const id=++timerId; activeTimers.add(id); return id;},
  clearInterval(id){activeTimers.delete(id); if(activeTimers.size===0) timerFn=null;},
  document:{
    addEventListener(){},
    getElementById(id){ return elements[id] || (elements[id]=makeEl(id)); },
    querySelector(sel){ if(sel==='#statusTable tbody') return elements.statusTbody||(elements.statusTbody=makeEl('statusTbody')); return makeEl(sel); },
    querySelectorAll(){return[];},
    createElement(tag){ return tag==='canvas'?makeCanvas():makeEl(tag); }
  },
  window:{addEventListener(){}, devicePixelRatio:1, scrollY:0, scrollTo(){}}, location:{href:'http://localhost/'}, history:{replaceState(){}}, URL
};
vm.createContext(ctx);
vm.runInContext(code, ctx, {timeout:60000});
const report=vm.runInContext(`
(function(){
  rebuildScenario('OTF_LONG');
  state.t=0; state.replaySpeed=10; state.playing=false; state.timer=null;
  let renderCount=0;
  renderReplayFrame=function(){ renderCount += 1; };
  toggleReplay();
  const start={t:state.t, playing:state.playing, timer:!!state.timer, button:document.getElementById('playButton').textContent};
  return {start, renderCount};
})()
`, ctx, {timeout:60000});
function tick(ms){ fakeNow += ms; if(!timerFn) throw new Error('timerFn missing before tick'); timerFn(); }
let failures=[];
if(!report.start.playing || !report.start.timer || report.start.button!=='Pause replay') failures.push('Play did not enter running state');
try { tick(250); } catch(e){ failures.push('first tick threw: '+e.message); }
const after1=vm.runInContext(`({t:state.t, playing:state.playing, timer:!!state.timer})`, ctx);
try { tick(250); } catch(e){ failures.push('second tick threw: '+e.message); }
const after2=vm.runInContext(`({t:state.t, playing:state.playing, timer:!!state.timer})`, ctx);
vm.runInContext(`pauseReplay();`, ctx);
const paused=vm.runInContext(`({t:state.t, playing:state.playing, timer:state.timer, button:document.getElementById('playButton').textContent})`, ctx);
const pausedT=paused.t;
if(timerFn){ try { tick(500); } catch(e){ /* no timer expected */ } }
const afterPausedTick=vm.runInContext(`({t:state.t, playing:state.playing, timer:state.timer})`, ctx);
vm.runInContext(`toggleReplay();`, ctx);
try { tick(250); } catch(e){ failures.push('tick after second play threw: '+e.message); }
const afterSecondPlayTick=vm.runInContext(`({t:state.t, playing:state.playing, timer:!!state.timer})`, ctx);
vm.runInContext(`pauseReplay();`, ctx);
const finalPause=vm.runInContext(`({t:state.t, playing:state.playing, timer:state.timer, button:document.getElementById('playButton').textContent})`, ctx);
if(!(after1.t>0)) failures.push('time did not advance after first tick: '+JSON.stringify(after1));
if(!(after2.t>after1.t)) failures.push('time did not advance after second tick: '+JSON.stringify({after1,after2}));
if(paused.playing || paused.timer!==null || paused.button!=='Play replay') failures.push('pause state invalid: '+JSON.stringify(paused));
if(afterPausedTick.t!==pausedT) failures.push('time advanced after pause: '+JSON.stringify({pausedT, afterPausedTick}));
if(!(afterSecondPlayTick.t>pausedT)) failures.push('time did not advance after second play: '+JSON.stringify({pausedT, afterSecondPlayTick}));
if(finalPause.playing || finalPause.timer!==null || finalPause.button!=='Play replay') failures.push('final pause invalid: '+JSON.stringify(finalPause));
if(activeTimers.size!==0) failures.push('active timers remain after final pause: '+activeTimers.size);
const out={start:report.start, after1, after2, paused, afterPausedTick, afterSecondPlayTick, finalPause, activeTimers:Array.from(activeTimers), failures};
fs.writeFileSync(path.join(__dirname,'validation_report_v3_8_replay_advancement.json'), JSON.stringify(out,null,2));
console.log(JSON.stringify(out,null,2));
process.exit(failures.length?1:0);
