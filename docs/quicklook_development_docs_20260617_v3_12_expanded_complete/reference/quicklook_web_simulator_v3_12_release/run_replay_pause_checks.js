#!/usr/bin/env node
const fs=require('fs'), vm=require('vm'), path=require('path');
const code=fs.readFileSync(path.join(__dirname,'app.js'),'utf8');
let nextTimerId=1;
const activeTimers=new Set();
function fakeSetInterval(fn, ms){ const id=nextTimerId++; activeTimers.add(id); return id; }
function fakeClearInterval(id){ activeTimers.delete(id); }
const fakeElements={
  playButton:{textContent:'Play replay'},
};
const ctx={
  console, Math, Float32Array, Int32Array, Array, Object, Number, String, RegExp, Date, parseInt, parseFloat, isFinite,
  setInterval:fakeSetInterval, clearInterval:fakeClearInterval,
  document:{
    addEventListener(){},
    getElementById(id){ return fakeElements[id] || (fakeElements[id]={textContent:'', value:'', checked:false, addEventListener(){}}); },
    querySelector(){return {innerHTML:'', children:[], addEventListener(){}};},
    querySelectorAll(){return[];},
    createElement(){return {className:'', classList:{add(){},remove(){}}, style:{}, dataset:{}, children:[], appendChild(){}, addEventListener(){}, querySelector(){return {getContext(){return {};}, getBoundingClientRect(){return {width:100,height:100}}};}, innerHTML:''};}
  },
  window:{addEventListener(){}, devicePixelRatio:1, scrollY:0, scrollTo(){}}, location:{href:'http://localhost/'}, history:{replaceState(){}}, URL
};
vm.createContext(ctx); vm.runInContext(code,ctx,{timeout:60000});
const report = vm.runInContext(`
(function(){
  state.playing=false; state.timer=null; document.getElementById('playButton').textContent='Play replay';
  toggleReplay();
  const afterPlay={playing:state.playing, timer:state.timer, button:document.getElementById('playButton').textContent};
  toggleReplay();
  const afterPause={playing:state.playing, timer:state.timer, button:document.getElementById('playButton').textContent};
  toggleReplay();
  const afterSecondPlay={playing:state.playing, timer:state.timer, button:document.getElementById('playButton').textContent};
  pauseReplay();
  const afterExplicitPause={playing:state.playing, timer:state.timer, button:document.getElementById('playButton').textContent};
  pauseReplay();
  const afterSecondPause={playing:state.playing, timer:state.timer, button:document.getElementById('playButton').textContent};
  return {afterPlay, afterPause, afterSecondPlay, afterExplicitPause, afterSecondPause};
})()
`, ctx, {timeout:60000});
const failures=[];
if(!report.afterPlay.playing || !report.afterPlay.timer || report.afterPlay.button!=='Pause replay') failures.push('play did not start correctly');
if(report.afterPause.playing || report.afterPause.timer!==null || report.afterPause.button!=='Play replay') failures.push('pause did not stop correctly');
if(!report.afterSecondPlay.playing || !report.afterSecondPlay.timer || report.afterSecondPlay.button!=='Pause replay') failures.push('second play did not start correctly');
if(report.afterExplicitPause.playing || report.afterExplicitPause.timer!==null || report.afterExplicitPause.button!=='Play replay') failures.push('explicit pause did not stop correctly');
if(report.afterSecondPause.playing || report.afterSecondPause.timer!==null || report.afterSecondPause.button!=='Play replay') failures.push('second pause not idempotent');
if(activeTimers.size!==0) failures.push('fake active timers still remain: '+activeTimers.size);
const out={report, activeTimers:Array.from(activeTimers), failures};
fs.writeFileSync(path.join(__dirname,'validation_replay_pause_v2_23.json'), JSON.stringify(out,null,2));
console.log(JSON.stringify(out,null,2));
process.exit(failures.length?1:0);
