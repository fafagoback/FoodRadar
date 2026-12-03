import {createV10Catalog} from "./catalog-v10-engine.js";
let catalog=null,seq=0,tail=Promise.resolve();
const pending=new Map();
function query(sql){
  return new Promise((resolve,reject)=>{
    const id=++seq;
    pending.set(id,{resolve,reject});
    self.postMessage({type:"sql",id,sql});
  });
}
self.onmessage=event=>{
  const m=event.data;
  if(m.type==="sql-result"){
    const p=pending.get(m.id);
    if(!p)return;
    pending.delete(m.id);
    if(m.error)p.reject(Error(m.error));else p.resolve(m.rows);
    return;
  }
  if(m.type!=="call")return;
  const run=async()=>{
    try{
      if(m.method==="init"){
        catalog=createV10Catalog({meta:m.args[0],query});
        self.postMessage({type:"result",id:m.id,value:true});
      }else{
        if(!catalog||!Object.prototype.hasOwnProperty.call(catalog,m.method))throw Error("Unknown V10 catalog method");
        const value=await catalog[m.method](...m.args);
        self.postMessage({type:"result",id:m.id,value});
      }
    }catch(error){self.postMessage({type:"result",id:m.id,error:String(error?.message||error)});}
  };
  tail=tail.then(run,run);
};
