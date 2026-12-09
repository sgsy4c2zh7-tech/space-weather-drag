/* Shared SGP4 / pass routines. Uses public satellite.js 6.0.1 API. */
(function (root) {
  'use strict';
  const RAD = Math.PI / 180, DEG = 1/RAD;
  const DAY = 86400000;
  function look(rec, observer, ms) {
    const t = new Date(ms), p = satellite.propagate(rec, t);
    if (!p || !p.position || !Number.isFinite(p.position.x)) throw Error('SGP4伝搬不能（軌道データの有効性を確認してください）');
    const gmst = satellite.gstime(t), ecf = satellite.eciToEcf(p.position, gmst);
    const a = satellite.ecfToLookAngles({latitude:observer.lat*RAD,longitude:observer.lon*RAD,height:observer.alt/1000}, ecf);
    const g = satellite.eciToGeodetic(p.position,gmst);
    const value = {t:ms, az:(a.azimuth*DEG+360)%360, el:a.elevation*DEG, range:a.rangeSat, lat:g.latitude*DEG, lon:g.longitude*DEG, height:g.height};
    if (!Object.values(value).every(Number.isFinite)) throw Error('SGP4計算結果が無効です');
    return value;
  }
  function refine(sample, lo, hi, min, entering) {
    while(hi-lo>1000){const m=Math.floor((lo+hi)/2); const above=sample(m).el>=min; if(above===entering) hi=m; else lo=m;}
    return entering?hi:lo;
  }
  function maxBetween(sample,a,b) {
    while(b-a>2000){const u=Math.floor(a+(b-a)/3), v=Math.floor(b-(b-a)/3); if(sample(u).el<sample(v).el)a=u;else b=v;}
    return [sample(a),sample(Math.floor((a+b)/2)),sample(b)].reduce((x,y)=>x.el>=y.el?x:y);
  }
  function passes(sample, start, end, min, progress=()=>{}, step=10000) {
    let prev=sample(start), active=prev.el>=min?{start:prev,peak:prev,peakLeft:start,peakRight:Math.min(end,start+step),clippedStart:true}:null;
    const result=[];
    function finish(last, clippedEnd) {
      const refined=maxBetween(sample,Math.max(active.start.t,active.peakLeft),Math.min(last.t,active.peakRight));
      const peak=[refined,active.peak,last,active.start].reduce((a,b)=>a.el>=b.el?a:b);
      const count=Math.min(180,Math.max(2,Math.ceil((last.t-active.start.t)/15000)));
      const path=Array.from({length:count+1},(_,i)=>{const p=sample(Math.round(active.start.t+(last.t-active.start.t)*i/count));return {t:p.t,az:p.az,el:p.el,lat:p.lat,lon:p.lon};});
      result.push({start:active.start,peak,end:last,clippedStart:active.clippedStart,clippedEnd,path}); active=null;
    }
    for(let t=Math.min(end,start+step);t>prev.t;t=Math.min(end,t+step)){
      const cur=sample(t), above=cur.el>=min, before=prev.el>=min;
      if(above&&!before){const s=sample(refine(sample,prev.t,t,min,true));active={start:s,peak:s,peakLeft:s.t,peakRight:t,clippedStart:false};}
      if(active&&above&&cur.el>=active.peak.el){active.peak=cur;active.peakLeft=prev.t;active.peakRight=Math.min(end,t+step);}
      if(active&&!above&&before)finish(sample(refine(sample,prev.t,t,min,false)),false);
      if(!active&&!above&&!before&&t-prev.t>=2000){/* check a midpoint to reduce missed short passes */
        const mid=sample(Math.floor((prev.t+t)/2)); if(mid.el>=min){const s=sample(refine(sample,prev.t,mid.t,min,true));active={start:s,peak:mid,peakLeft:s.t,peakRight:t,clippedStart:false};finish(sample(refine(sample,mid.t,t,min,false)),false);}
      }
      prev=cur; if((t-start)%(step*1000)===0||t===end)progress((t-start)/(end-start));
    }
    if(active)finish(prev,true);
    return result;
  }
  root.ObsCore={look,passes,DAY};
})(typeof self==='undefined'?globalThis:self);
