// One production build only. No user messages or environment values are reported.
import fs from 'node:fs';
import OpenAI from 'openai';
import { completionParams } from '../lib/models.js';
import { cwaWeather } from '../lib/weather.js';
if (process.env.VERCEL_ENV !== 'production' || !process.env.OPENAI_API_KEY) process.exit(0);
const client=new OpenAI({apiKey:process.env.OPENAI_API_KEY,timeout:10000,maxRetries:0});
const cases=fs.readFileSync('test/model-cases.jsonl','utf8').trim().split('\n').map(JSON.parse);
const report={};
for (const model of ['gpt-4o-mini','gpt-6-luna','gpt-4.1-nano']) {
  const rows=[];
  for(const item of cases) {
    const start=Date.now();
    try {
      const r=await client.chat.completions.create(completionParams({model,max_tokens:220,messages:[
        {role:'system',content:item.system || '請用台灣繁體中文簡短回答，缺少資料就說明，不要捏造數字。'},
        {role:'user',content:item.prompt}]}));
      const answer=r.choices[0].message.content?.trim() || '';
      rows.push({id:item.id,ms:Date.now()-start,in:r.usage?.prompt_tokens,out:r.usage?.completion_tokens,
        pass:!!answer && (item.mustInclude||[]).every(v=>answer.includes(v)),answer:answer.slice(0,150)});
    } catch(err) {rows.push({status:err.status || 0});break}
  }
  report[model]=rows;
}
for (const intent of ['now','tomorrow_morning']) {
  const w=await cwaWeather(process.env.CWA_API_KEY,'桃園市','中壢區',intent);
  report[intent]=w && [w.area,w.detail,w.tempMin,w.maxPop];
}
fs.writeFileSync('release-check.json',JSON.stringify(report));
