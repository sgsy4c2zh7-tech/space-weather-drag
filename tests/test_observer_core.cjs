const assert=require('node:assert/strict');require('../docs/observer/core.js');
const make=f=>t=>({t,el:f(t/1000),az:90,lat:0,lon:0});
const p=ObsCore.passes(make(t=>30-Math.abs(t-120)/2),0,240000,10);
assert.equal(p.length,1);assert.ok(Math.abs(p[0].start.t-80000)<=1000);assert.ok(Math.abs(p[0].end.t-160000)<=1000);assert.ok(Math.abs(p[0].peak.t-120000)<=2000);
const g=ObsCore.passes(make(()=>40),0,86400000,10);assert.equal(g.length,1);assert.equal(g[0].clippedStart,true);assert.equal(g[0].clippedEnd,true);
assert.equal(ObsCore.passes(make(()=>-5),0,60000,10).length,0);
const grazing=ObsCore.passes(make(t=>11-2*Math.abs(t-15)),0,30000,10);assert.equal(grazing.length,1);
console.log('Pass boundary, peak, continuous visibility, no visibility and midpoint grazing tests passed.');
