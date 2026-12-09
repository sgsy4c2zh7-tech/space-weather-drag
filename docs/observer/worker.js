importScripts('https://cdnjs.cloudflare.com/ajax/libs/satellite.js/6.0.1/satellite.min.js','core.js');
self.onmessage=({data})=>{
  try{
    const rec=satellite.json2satrec(data.omm);
    const result=ObsCore.passes(t=>ObsCore.look(rec,data.observer,t),data.start,data.start+7*ObsCore.DAY,data.min,p=>postMessage({progress:p}),10000);
    postMessage({result});
  }catch(e){postMessage({error:String(e.message||e)});}
};
