#!/usr/bin/env node
const fs=require('fs');
const code=fs.readFileSync('app.js','utf8');
const checks=[
  ['wall-clock replay clock', code.includes('elapsedSec') && code.includes('replayLastWallMs')],
  ['fractional dump accumulator', code.includes('replayDumpRemainder') && code.includes('Math.floor(replayDumpRemainder)')],
  ['render cadence separated', code.includes('REPLAY_LIGHT_RENDER_INTERVAL_MS') && code.includes('lastLightRenderMs')],
  ['no fixed-step replay formula', !code.includes('Math.round((state.replaySpeed*PLAY_INTERVAL_MS/1000)/DUMP_DT_SEC)')]
];
const failures=checks.filter(c=>!c[1]);
console.log(JSON.stringify({checks:checks.map(([name,ok])=>({name,ok})), failures}, null, 2));
process.exit(failures.length?1:0);
