#!/usr/bin/env node
const fs=require('fs'), vm=require('vm'), path=require('path');
const code=fs.readFileSync(path.join(__dirname,'app.js'),'utf8');
const ctx={console, Math, Float32Array, Int32Array, Array, Object, Number, String, RegExp, Date, parseInt, parseFloat, isFinite,
  document:{addEventListener(){}, getElementById(){throw new Error('no DOM in logic check')}, querySelector(){throw new Error('no DOM')}, querySelectorAll(){return[]}, createElement(){return{};}},
  window:{addEventListener(){},devicePixelRatio:1,scrollY:0,scrollTo(){}},
  location:{href:'http://localhost/'}, history:{replaceState(){}}, URL, setInterval, clearInterval};
vm.createContext(ctx);
vm.runInContext(code,ctx,{timeout:60000});
const report = vm.runInContext(`
(function(){
  const failures=[];
  function check(name, ok, detail){ if(!ok) failures.push({name, detail}); return {name, ok, detail}; }
  const checks=[];
  checks.push(check('radio scan scenario exists', !!scenarios.RADIO_POINTING_SCAN, scenarios.RADIO_POINTING_SCAN));
  checks.push(check('radio point scenario exists', !!scenarios.RADIO_POINTING_POINT, scenarios.RADIO_POINTING_POINT));
  checks.push(check('skydip scenario exists', !!scenarios.SKYDIP && scenarios.SKYDIP.runtimeCommand===true, scenarios.SKYDIP));
  function modesFor(scenario){
    rebuildScenario(scenario);
    const modes=[...new Set(obs.schedule.map(s=>s.mode))];
    return {modes, n:obs.schedule.length, onItems:obs.onItems.length, skydipPoints:obs.skydipPoints.length};
  }
  const rpScan=modesFor('RADIO_POINTING_SCAN');
  checks.push(check('radio scan has ON and OTHER', rpScan.modes.includes('ON') && rpScan.modes.includes('OTHER'), rpScan));
  const rpPoint=modesFor('RADIO_POINTING_POINT');
  checks.push(check('radio point has point ON items', rpPoint.onItems>0 && rpPoint.modes.includes('ON'), rpPoint));
  const sky=modesFor('SKYDIP');
  checks.push(check('skydip uses HOT/SKY/OTHER and no OFF', sky.modes.includes('HOT') && sky.modes.includes('SKY') && sky.modes.includes('OTHER') && !sky.modes.includes('OFF'), sky));
  rebuildScenario('OTF_LONG');
  state.t=obs.schedule.length-1;
  state.accumulationScope='all_repeats';
  let repAll=repeatSummaryAtTime(state.t);
  state.accumulationScope='current_repeat';
  let repCur=repeatSummaryAtTime(state.t);
  checks.push(check('repeat current/all counts differ for repeated observation', repAll.allCount > repCur.curCount && repCur.repeats>1, {repAll, repCur}));
  state.scenario='RADIO_POINTING_SCAN'; rebuildScenario('RADIO_POINTING_SCAN'); state.t=obs.schedule.length-1; state.accumulationScope='all_repeats'; state.specAvgSec=5;
  checks.push(check('radio scan spectrum rule mentions scan integration', spectrumRuleText().includes('RadioPointing scan') && spectrumRuleText().includes('5 s'), spectrumRuleText()));
  state.scenario='RADIO_POINTING_POINT'; rebuildScenario('RADIO_POINTING_POINT'); state.t=obs.schedule.length-1;
  checks.push(check('radio point spectrum rule mentions completed point', spectrumRuleText().includes('RadioPointing point') && spectrumRuleText().includes('30 s'), spectrumRuleText()));
  state.scenario='SKYDIP'; rebuildScenario('SKYDIP'); state.t=obs.schedule.length-1;
  checks.push(check('skydip spectrum rule is runtime command', spectrumRuleText().includes('runtime command') && obs.skydipPoints.length===7, {rule:spectrumRuleText(), points:obs.skydipPoints.length}));
  state.scenario='OTF_LONG'; rebuildScenario('OTF_LONG'); state.t=18000; state.dataSource='direct_local';
  let direct=dataSyncState();
  state.dataSource='rsync_5s'; let mirror=dataSyncState();
  checks.push(check('direct local zero lag', direct.lagSec===0 && direct.dataIdx===direct.obsIdx, direct));
  checks.push(check('rsync never reads future data', mirror.dataIdx <= mirror.obsIdx && mirror.lagSec>=0, mirror));
  return {checks, failures};
})()
`,ctx,{timeout:120000});
fs.writeFileSync(path.join(__dirname,'validation_report_v3_5_logic.json'), JSON.stringify(report,null,2));
console.log(JSON.stringify(report,null,2));
process.exit(report.failures.length ? 1 : 0);
