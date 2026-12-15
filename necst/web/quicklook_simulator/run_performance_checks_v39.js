#!/usr/bin/env node
const fs=require('fs'), vm=require('vm'), path=require('path');
const code=fs.readFileSync(path.join(__dirname,'app.js'),'utf8');
const ctx={console, Math, Float32Array, Float64Array, Int32Array, Array, Object, Number, String, RegExp, Date, parseInt, parseFloat, isFinite,
  document:{addEventListener(){}, getElementById(){throw new Error('no DOM in perf check')}, querySelector(){throw new Error('no DOM')}, querySelectorAll(){return[]}, createElement(){return{};}},
  window:{addEventListener(){},devicePixelRatio:1,scrollY:0,scrollTo(){}}, location:{href:'http://localhost/'}, history:{replaceState(){}}, URL, setInterval, clearInterval};
vm.createContext(ctx); vm.runInContext(code,ctx,{timeout:60000});
const report = vm.runInContext(`
(function(){
  function ms(fn){ const t0=Date.now(); const out=fn(); return {ms:Date.now()-t0, out}; }
  rebuildScenario('OTF_LONG'); state.tpView='overview'; state.tpScale='raw'; state.accumulationScope='all_repeats'; state.specAvgSec=5; sanitizeRanges();
  state.t=12000;
  const tp1=ms(()=>getVisibleBinCache());
  const tp2=ms(()=>getVisibleBinCache());
  const s1=ms(()=>spectraBundle(0,state.t));
  const s2=ms(()=>spectraBundle(0,state.t));
  // Advance by 500 dumps (50 s). v3.12 should extend the running mean rather than rebuild from unit 0.
  state.t=12500;
  const s3=ms(()=>spectraBundle(0,state.t));
  const allProducts=ms(()=>{ for(let p=0;p<N_PRODUCT;p++) spectraBundle(p,state.t); return N_PRODUCT; });
  return {
    scenario:'OTF_LONG', products:N_PRODUCT, dumps:obs.schedule.length,
    tpOverviewFirstMs:tp1.ms, tpOverviewCachedMs:tp2.ms, tpBins:tp1.out.allBins[0].length,
    selectedFirstMs:s1.ms, selectedCachedMs:s2.ms, selectedIncrementalAdvanceMs:s3.ms,
    allProductIncrementalMs:allProducts.ms,
    averageCacheSize:averageSpectrumCache.size, currentSpectrumCacheSize:currentSpectrumCache.size,
    failures:[]
  };
})()
`,ctx,{timeout:180000});
if(!(report.tpOverviewCachedMs <= report.tpOverviewFirstMs)) report.failures.push('TP cache did not help');
if(!(report.selectedCachedMs <= report.selectedFirstMs)) report.failures.push('selected spectra cache did not help');
if(!(report.selectedIncrementalAdvanceMs < report.selectedFirstMs * 1.2 + 50)) report.failures.push('incremental advance appears to rebuild too much history');
fs.writeFileSync(path.join(__dirname,'validation_report_v3_9_performance.json'), JSON.stringify(report,null,2));
console.log(JSON.stringify(report,null,2));
process.exit(report.failures.length?1:0);
