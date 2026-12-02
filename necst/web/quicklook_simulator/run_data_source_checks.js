#!/usr/bin/env node
const fs=require('fs'), vm=require('vm'), path=require('path');
const code=fs.readFileSync(path.join(__dirname,'app.js'),'utf8');
const ctx={console, Math, Float32Array, Int32Array, Array, Object, Number, String, RegExp, Date, parseInt, parseFloat, isFinite,
  document:{addEventListener(){}, getElementById(){throw new Error('no dom')}, querySelector(){throw new Error('no dom')}, querySelectorAll(){return[]}, createElement(){return{};}},
  window:{addEventListener(){},devicePixelRatio:1,scrollY:0,scrollTo(){}}, location:{href:'http://localhost/'}, history:{replaceState(){}}, URL, setInterval, clearInterval};
vm.createContext(ctx); vm.runInContext(code,ctx,{timeout:60000});
const report = vm.runInContext(`
(function(){
  state.scenario='OTF_LONG'; rebuildScenario('OTF_LONG');
  const t=dumps(1800); // 30 min into the observation
  state.t=t;
  const checks=[];
  state.dataSource='direct_local'; let direct=dataSyncState(); checks.push({name:'direct local has zero lag', ok:direct.dataIdx===direct.obsIdx && direct.lagSec===0, detail:direct});
  state.dataSource='rsync_1s'; let r1=dataSyncState(); checks.push({name:'rsync 1s is not ahead of observed time', ok:r1.dataIdx<=r1.obsIdx && r1.lagSec>=0, detail:r1});
  state.dataSource='rsync_5s'; let r5=dataSyncState(); checks.push({name:'rsync 5s has finite lag', ok:r5.dataIdx<r5.obsIdx && r5.lagSec>0 && r5.lagSec<20, detail:r5});
  state.dataSource='rsync_10s'; let r10=dataSyncState(); checks.push({name:'rsync 10s has larger or equal lag than 1s', ok:r10.lagSec>=r1.lagSec, detail:{r1_lag:r1.lagSec,r10_lag:r10.lagSec}});
  state.dataSource='rsync_bursty'; let rb=dataSyncState(); checks.push({name:'bursty rsync never reads future records', ok:rb.dataIdx<=rb.obsIdx && rb.lagSec>=0, detail:rb});
  const before=state.t; state.dataSource='rsync_5s'; const used=withDataTime(function(s){ return {insideT:state.t, dataIdx:s.dataIdx, obsIdx:s.obsIdx}; });
  checks.push({name:'withDataTime uses data index and restores observed index', ok:used.insideT===used.dataIdx && state.t===before, detail:{before,after:state.t,used}});
  return {checks, failures:checks.filter(c=>!c.ok)};
})()
`, ctx, {timeout:120000});
console.log(JSON.stringify(report,null,2));
process.exit(report.failures.length?1:0);
