import test from 'node:test';
import assert from 'node:assert/strict';
import { parseLucky, luckyReply, draw } from '../lib/lucky.js';
import { forecast,stationFor } from '../lib/weather.js';
import { dailyBars,fugle } from '../lib/market.js';

test('recent three draws are excluded, including full-width numbers', async ()=>{
  const all = [];
  for(let i=0;i<4;i++) {
    const reply=await luckyReply('請給我５個幸運號碼','sample',null);
    all.push(...reply.split('\n')[1].split('、'));
  }
  assert.equal(new Set(all).size,20);
  assert.equal(parseLucky('幸運號碼為什麼都一樣'),null);
  assert.ok(parseLucky('1到4給我五個幸運號碼').error);
  const nums=draw(parseLucky('1到6給我五個幸運號碼'),[[1,2,3,4,5]]);
  assert.ok(nums.includes(6));
  assert.equal(new Set(nums).size,5);
});
const now=Date.parse('2026-12-14T20:00:00+08:00');
test('evening issuance selects actual forecast intervals and missing rain remains unknown',()=>{
  const spans=[['14 18','15 06','16'],['15 06','15 18','22'],['15 18','16 06','18']];
  const location={weatherElement:[{elementName:'MinT',time:spans.map(([a,b,v])=>({
    startTime:'2026-12-'+a+':00:00',endTime:'2026-12-'+b+':00:00',parameter:{parameterName:v}
  }))}]};
  assert.equal(forecast(location,'tonight',now).tempMin,16);
  assert.equal(forecast(location,'tomorrow_morning',now).tempMin,22);
  assert.equal(forecast(location,'tomorrow_evening',now).tempMin,18);
  assert.equal(forecast(location,'tonight',now).maxPop,null);
  assert.equal(forecast(location,'afternoon',now),null);
});
test('town forecast uses PoP and ignores blank fields and bad temperatures',()=>{
  const row=(ElementName,v)=>({ElementName,Time:[{DataTime:'2026-12-14T20:00:00+08:00',ElementValue:[v]}]});
  const data={WeatherElement:[row('溫度',{Temperature:'19'}),row('溫度',{Temperature:'-99'}),row('3小時降雨機率',{ProbabilityOfPrecipitation:'70'})]};
  const f=forecast(data,'soon',now);
  assert.equal(f.tempMin,19); assert.equal(f.maxPop,70);
});
test('nearest valid station excludes old and out-of-county observations',()=>{
  const station=(county,x,temp=20)=>({ObsTime:{DateTime:new Date(now).toISOString()},GeoInfo:{CountyName:county,
    Coordinates:[{StationLatitude:25,StationLongitude:x}]},WeatherElement:{AirTemperature:temp}});
  const right=station('臺北市',121.51);
  const old={...right,ObsTime:{DateTime:'2026-12-14T03:00:00+08:00'}};
  assert.equal(stationFor([old,station('新北市',121.5),station('臺北市',121.5,-99),station('臺北市',121.6),right],'台北市',null,25,121.5,now).s,right);
});
test('FinMind rejects invalid OHLC and mismatched stocks',()=>{
  const bar={stock_id:'2330',date:'2025-01-02',open:20,max:22,min:19,close:21,Trading_Volume:1000};
  assert.equal(dailyBars([bar,bar,{...bar,date:'2025-01-03',max:10},{...bar,date:'2025-01-04',stock_id:'0050'}],'2330').length,1);
});
test('Fugle uses the last execution, never a trial quote',async t=>{
  const prior=process.env.FUGLE_API_KEY;
  process.env.FUGLE_API_KEY='mock';
  t.after(()=>{if(prior) process.env.FUGLE_API_KEY=prior;else delete process.env.FUGLE_API_KEY});
  const q={symbol:'2330',previousClose:10,lastPrice:20,lastTrade:{price:11,time:Date.now()*1000}};
  t.mock.method(globalThis,'fetch',async()=>({ok:true,json:async()=>q}));
  assert.equal((await fugle({code:'2330'},180)).price,11);
  q.lastTrade.time = (Date.now()-3600000)*1000;
  assert.equal(await fugle({code:'2330'},180),null);
  q.lastTrade.time = Date.now()*1000;
  q.isTrial=true;
  assert.equal(await fugle({code:'2330'},180),null);
});
