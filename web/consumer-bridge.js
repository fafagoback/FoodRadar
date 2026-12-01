// Run SQLite workers on the FR origin; consumers never download a duplicate database.
import {metadata,consumerStores,consumerMenu,consumerPriceIndex} from './sqlite-catalog.js';
const allowedOrigin='https://hub-google.github.io';
const protocol='fr-catalog-v1';
function checkedLocation(value){
  if(!value||!value.enabled)return null;
  const {latitude,longitude,radiusKm}=value;
  if(![latitude,longitude,radiusKm].every(Number.isFinite)||Math.abs(latitude)>90||Math.abs(longitude)>180||radiusKm<=0)throw Error('Invalid location');
  return {latitude,longitude,radiusKm,enabled:true};
}
window.addEventListener('message',async event=>{
  if(event.origin!==allowedOrigin||event.source!==window.parent)return;
  const {channel,id,method,args}=event.data||{};
  if(channel!==protocol||typeof id!=='string'||id.length>100||!Array.isArray(args))return;
  try{
    let value;
    switch(method){
      case 'ping':value={source:'FoodRadar',storage:'HF SQLite',pointer:'DB/current.json'};break;
      case 'metadata':value=await metadata();break;
      case 'stores':value=await consumerStores(checkedLocation(args[0]),String(args[1]||'').slice(0,200));break;
      case 'menu':value=await consumerMenu(String(args[0]||'').slice(0,100));break;
      case 'priceIndex':value=await consumerPriceIndex(checkedLocation(args[0]));break;
      default:throw Error('Unknown read-only method');
    }
    event.source.postMessage({channel:protocol,id,ok:true,value},allowedOrigin);
  }catch(e){event.source.postMessage({channel:protocol,id,ok:false,error:String(e?.message||e)},allowedOrigin);}
});
window.parent.postMessage({channel:protocol,ready:true},allowedOrigin);
