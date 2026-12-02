#!/usr/bin/env node
const fs=require('fs'), vm=require('vm'), path=require('path');
const code=fs.readFileSync(path.join(__dirname,'app.js'),'utf8');

let nextTimerId=1;
const activeTimers=new Set();
function fakeSetInterval(fn, ms){ const id=nextTimerId++; activeTimers.add(id); return id; }
function fakeClearInterval(id){ activeTimers.delete(id); }

class FakeEl {
  constructor(id){ this.id=id; this.value=''; this.checked=false; this.textContent=''; this._innerHTML=''; this.listeners={}; this.style={}; this.children=[]; this.dataset={}; this.classList={add(){}, remove(){}, contains(){return false;}}; }
  addEventListener(type, cb){ this.listeners[type]=cb; }
  set innerHTML(v){ this._innerHTML=String(v); }
  get innerHTML(){ return this._innerHTML; }
  appendChild(ch){ this.children.push(ch); return ch; }
  querySelector(sel){ return new FakeEl('nested-'+sel); }
  getBoundingClientRect(){ return {width:800,height:240}; }
  getContext(){ return {setTransform(){}, fillRect(){}, strokeRect(){}, beginPath(){}, moveTo(){}, lineTo(){}, stroke(){}, fillText(){}, save(){}, restore(){}, translate(){}, rotate(){}, setLineDash(){}, set fillStyle(v){}, set strokeStyle(v){}, set lineWidth(v){}, set font(v){}, set textAlign(v){}}; }
}
const ids=[...fs.readFileSync(path.join(__dirname,'index.html'),'utf8').matchAll(/id="([^"]+)"/g)].map(m=>m[1]);
const elements={};
for(const id of ids) elements[id]=new FakeEl(id);
elements.playButton.textContent='Play replay';
elements.pauseOnSelect.checked=true;
const tbody=new FakeEl('statusTbody');
const document={
  addEventListener(){},
  getElementById(id){ if(!elements[id]) elements[id]=new FakeEl(id); return elements[id]; },
  querySelector(sel){ if(sel==='#statusTable tbody') return tbody; return new FakeEl(sel); },
  querySelectorAll(sel){ return []; },
  createElement(tag){ return new FakeEl(tag); }
};
const ctx={console, Math, Float32Array, Int32Array, Array, Object, Number, String, RegExp, Date, parseInt, parseFloat, isFinite,
  setInterval:fakeSetInterval, clearInterval:fakeClearInterval,
  document, window:{addEventListener(){},devicePixelRatio:1,scrollY:0,scrollTo(){}},
  location:{href:'http://localhost/'}, history:{replaceState(){}}, URL};
vm.createContext(ctx);
vm.runInContext(code, ctx, {timeout:60000});

const report = vm.runInContext(`
(function(){
  const failures=[];
  function check(name, ok, detail){ if(!ok) failures.push({name, detail}); return {name, ok, detail}; }
  rebuildScenario('OTF_LONG');
  setupControls();
  toggleReplay();
  const afterPlay={playing:state.playing, timer:!!state.timer, button:document.getElementById('playButton').textContent};
  const scenarioEl=document.getElementById('scenarioSelect');
  if(scenarioEl.listeners.pointerdown) scenarioEl.listeners.pointerdown({target:scenarioEl});
  const afterControlPointer={playing:state.playing, timer:state.timer, button:document.getElementById('playButton').textContent};
  toggleReplay();
  const productEl=document.getElementById('productSelect');
  if(productEl.listeners.focus) productEl.listeners.focus({target:productEl});
  const afterProductFocus={playing:state.playing, timer:state.timer, button:document.getElementById('playButton').textContent};
  return {
    checks:[
      check('play starts one timer', afterPlay.playing===true && afterPlay.timer===true && afterPlay.button==='Pause replay', afterPlay),
      check('control pointerdown pauses replay immediately', afterControlPointer.playing===false && afterControlPointer.timer===null && afterControlPointer.button==='Play replay', afterControlPointer),
      check('control focus pauses replay immediately', afterProductFocus.playing===false && afterProductFocus.timer===null && afterProductFocus.button==='Play replay', afterProductFocus),
      check('replay uses lightweight frame renderer', String(toggleReplay).includes('renderReplayFrame') && !String(toggleReplay).includes('renderAll(false)'), String(toggleReplay).slice(0,240)),
      check('heavy redraw is throttled', typeof HEAVY_RENDER_INTERVAL_MS==='number' && HEAVY_RENDER_INTERVAL_MS>=1000, HEAVY_RENDER_INTERVAL_MS)
    ],
    failures
  };
})();
`, ctx, {timeout:60000});
console.log(JSON.stringify(report,null,2));
process.exit(report.failures.length?1:0);
