#!/usr/bin/env node
const fs=require('fs'), vm=require('vm'), path=require('path');
const code=fs.readFileSync(path.join(__dirname,'app.js'),'utf8');
const ctx={console, Math, Float32Array, Int32Array, Array, Object, Number, String, RegExp, Date, parseInt, parseFloat, isFinite,
  document:{addEventListener(){}, getElementById(){throw new Error('no dom')}, querySelector(){throw new Error('no dom')}, querySelectorAll(){return[]}, createElement(){return{};}},
  window:{addEventListener(){},devicePixelRatio:1,scrollY:0,scrollTo(){}}, location:{href:'http://localhost/'}, history:{replaceState(){}}, URL, setInterval, clearInterval};
vm.createContext(ctx); vm.runInContext(code,ctx,{timeout:60000});
const q = `
(function(){
  function one(scenario, specsec, tfrac){
    state.scenario=scenario; rebuildScenario(scenario); state.specAvgSec=specsec; averageSpectrumCache.clear(); invalidateCaches();
    state.t=Math.max(0,Math.min(obs.schedule.length-1,Math.floor((obs.schedule.length-1)*tfrac))); sanitizeRanges();
    const evalCtx=statusEvaluationContext();
    const rows=evalCtx.rows;
    return {scenario, specsec, t:state.t, counts:evalCtx.counts, warnRows:rows.filter(r=>r.status==='warn').map(r=>productShort(r.product))};
  }
  return [one('OTF_LONG',5,0.03), one('GRID_LONG',5,0.03), one('PSW',5,0.95)];
})()`;
const cases = vm.runInContext(q, ctx, {timeout:120000});
const failures=[];
for(const c of cases){
  if((c.counts.warn||0) >= 20) failures.push({case:c, reason:'too many warn rows'});
  if((c.counts.ok||0)+(c.counts.watch||0) === 0) failures.push({case:c, reason:'no ok/watch rows'});
}
const report={cases, failures};
fs.mkdirSync(path.join(__dirname,'screenshots'),{recursive:true});
fs.writeFileSync(path.join(__dirname,'screenshots','status_validation_report.json'), JSON.stringify(report,null,2));
console.log(JSON.stringify(report,null,2));
process.exit(failures.length?1:0);
