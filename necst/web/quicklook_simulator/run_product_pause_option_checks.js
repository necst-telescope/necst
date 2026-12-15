#!/usr/bin/env node
const fs=require('fs'), vm=require('vm'), path=require('path');
const code=fs.readFileSync(path.join(__dirname,'app.js'),'utf8');
let nextTimerId=1; const activeTimers=new Set();
function fakeSetInterval(fn, ms){ const id=nextTimerId++; activeTimers.add(id); return id; }
function fakeClearInterval(id){ activeTimers.delete(id); }
class FakeEl{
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
const elements={}; for(const id of ids) elements[id]=new FakeEl(id);
elements.playButton.textContent='Play replay'; elements.pauseOnSelect.checked=true;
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
vm.createContext(ctx); vm.runInContext(code, ctx, {timeout:60000});
const report = vm.runInContext(`
(function(){
  const failures=[];
  function rec(name, ok, detail){ const r={name, ok:!!ok, detail}; if(!ok) failures.push(r); return r; }
  function start(){ if(state.playing || state.timer) pauseReplay(); toggleReplay(); }
  rebuildScenario('OTF_LONG'); setupControls();

  state.pauseOnSelect=false; document.getElementById('pauseOnSelect').checked=false;
  start();
  const beforeUnchecked={playing:state.playing,timer:!!state.timer,product:state.product};
  selectProduct(products[1].id);
  const afterUnchecked={playing:state.playing,timer:!!state.timer,product:state.product,button:document.getElementById('playButton').textContent};

  state.pauseOnSelect=true; document.getElementById('pauseOnSelect').checked=true;
  start();
  const beforeChecked={playing:state.playing,timer:!!state.timer,product:state.product};
  selectProduct(products[2].id);
  const afterChecked={playing:state.playing,timer:state.timer,product:state.product,button:document.getElementById('playButton').textContent};

  state.pauseOnSelect=false; document.getElementById('pauseOnSelect').checked=false;
  start();
  const productEl=document.getElementById('productSelect');
  if(productEl.listeners.pointerdown) productEl.listeners.pointerdown({target:productEl});
  const afterProductPointerUnchecked={playing:state.playing,timer:!!state.timer,button:document.getElementById('playButton').textContent};

  const scenarioEl=document.getElementById('scenarioSelect');
  if(scenarioEl.listeners.pointerdown) scenarioEl.listeners.pointerdown({target:scenarioEl});
  const afterOtherControlPointer={playing:state.playing,timer:state.timer,button:document.getElementById('playButton').textContent};

  return {checks:[
    rec('unchecked selectProduct keeps replay running', beforeUnchecked.playing && afterUnchecked.playing && afterUnchecked.timer && afterUnchecked.product===products[1].id, {beforeUnchecked,afterUnchecked}),
    rec('checked selectProduct pauses replay', beforeChecked.playing && afterChecked.playing===false && afterChecked.timer===null && afterChecked.product===products[2].id, {beforeChecked,afterChecked}),
    rec('unchecked product dropdown pointerdown does not pause', afterProductPointerUnchecked.playing===true && afterProductPointerUnchecked.timer===true, afterProductPointerUnchecked),
    rec('other controls still pause replay', afterOtherControlPointer.playing===false && afterOtherControlPointer.timer===null, afterOtherControlPointer)
  ], failures};
})();
`, ctx, {timeout:60000});
console.log(JSON.stringify(report,null,2));
process.exit(report.failures.length?1:0);
