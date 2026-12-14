import { taipeiDay, fetchJson, createSingleFlight } from './reliability.js';
const cache = createSingleFlight(180000);
const H = 3600000;
const norm = s => String(s || '').replaceAll('台','臺').trim();
const counties = '宜蘭縣 桃園市 新竹縣 苗栗縣 彰化縣 南投縣 雲林縣 嘉義縣 屏東縣 臺東縣 花蓮縣 澎湖縣 基隆市 新竹市 嘉義市 臺北市 高雄市 新北市 臺中市 臺南市 連江縣 金門縣'.split(' ');
function time(s) {
  if (!s) return NaN;
  return Date.parse(s.replace(' ','T') + (/Z$|[+-]\d\d:\d\d$/.test(s) ? '' : '+08:00'));
}
function numeric(v,min=-50,max=60) {
  return v != null && String(v).trim() && Number(v)>=min && Number(v)<=max ? Number(v) : null;
}
export function windowFor(intent, now) {
  const base = Date.parse(taipeiDay(now)+'T00:00:00+08:00');
  if (intent === 'soon' || intent === 'now') return [now,now+3*H];
  const day = intent.startsWith('tomorrow') ? 24 : intent === 'day_after' ? 48 : 0;
  const [a,b] = /evening|tonight/.test(intent) ? [18,24] : /morning/.test(intent) ? [6,12] : /afternoon/.test(intent) ? [12,18] : [0,24];
  return [Math.max(now,base+(day+a)*H),base+(day+b)*H];
}
export function forecast(location,intent,now=Date.now()) {
  const [start,end] = windowFor(intent,now);
  if (start >= end) return null;
  const fields = {};
  for (const e of location?.WeatherElement || location?.weatherElement || []) {
    const key = e.ElementName || e.elementName;
    for (const t of e.Time || e.time || []) {
      const a = time(t.StartTime || t.startTime || t.DataTime);
      const b = time(t.EndTime || t.endTime) || a+H;
      if (!(a<end && b>start)) continue;
      const param = Array.isArray(t.parameter) ? t.parameter[0] : t.parameter;
      const v = t.ElementValue?.[0] || {};
      const add = (name,x) => { if(x != null && x !== '') (fields[name] ??= []).push(x); };
      const value = param?.parameterName;
      if (key === 'Wx' || key === '天氣現象') add('wx',v.Weather ?? value);
      if (/^(MinT|MaxT|T|溫度)$/.test(key)) add('temp',numeric(v.Temperature ?? value));
      if (/^(AT|體感溫度)$/.test(key)) add('feels',numeric(v.ApparentTemperature));
      if (/^(PoP|PoP3h|3小時降雨機率)$/.test(key)) add('pop',numeric(v.ProbabilityOfPrecipitation ?? value,0,100));
      if (/^(RH|相對濕度)$/.test(key)) add('rh',numeric(v.RelativeHumidity,0,100));
    }
  }
  if (!fields.temp?.length) return null;
  const feels = fields.feels || fields.temp;
  return {mode:'forecast', source:'cwa',tempMin:Math.min(...fields.temp),tempMax:Math.max(...fields.temp),
    feelsMin:Math.min(...feels),feelsMax:Math.max(...feels),maxPop:fields.pop ? Math.max(...fields.pop) : null,
    humidityAvg:fields.rh ? fields.rh.reduce((a,b)=>a+b,0)/fields.rh.length : null,
    weatherText:[...new Set(fields.wx)].slice(0,3).join('、') || '天氣現象未提供'};
}
export function stationFor(stations,county,district,lat,lon,now=Date.now()) {
  const gps = Number.isFinite(lat) && Number.isFinite(lon);
  const matches = [];
  for (const s of stations) {
    const geo = s.GeoInfo, obs = s.WeatherElement;
    const at = time(s.ObsTime?.DateTime);
    if (!geo || norm(geo.CountyName)!==norm(county) || numeric(obs?.AirTemperature)==null ||
      !(at<=now+60000 && now-at<=90*60000)) continue;
    if (!gps && district && norm(geo.TownName)!==norm(district)) continue;
    let distance = norm(s.StationName) === norm(county).slice(0,-1) ? 0 : 1;
    if (gps) {
      const c = geo.Coordinates?.find(x=>x.CoordinateName==='WGS84') || geo.Coordinates?.[0];
      distance = Math.hypot((c?.StationLatitude-lat)*111,(c?.StationLongitude-lon)*102);
      if (!(distance<=20)) continue;
    }
    matches.push({s,at,distance});
  }
  return matches.sort((a,b)=>a.distance-b.distance || b.at-a.at)[0];
}
export async function cwaWeather(key, county, district, intent, lat, lon) {
  const i = counties.indexOf(norm(county));
  if (i<0) return null;
  const load = (dataset,params={}) => cache(dataset+JSON.stringify(params), async () => {
    const query = new URLSearchParams({Authorization:key,format:'JSON',...params});
    const body = await fetchJson('https://opendata.cwa.gov.tw/api/v1/rest/datastore/'+dataset+'?'+query,{},4500);
    return body.records;
  }).catch(()=>null);
  const target = async (town = district) => {
    if (town) {
      const dataset = 'F-D0047-'+String(1+i*4).padStart(3,'0');
      const data = await load(dataset,{LocationName:town});
      const loc = data?.Locations?.find(x=>norm(x.LocationsName)===norm(county))?.Location?.find(x=>norm(x.LocationName)===norm(town));
      const summary = forecast(loc,intent);
      if (summary) return {...summary,area:county+town,detail:'氣象署鄉鎮預報'};
    }
    if (['now','soon'].includes(intent)) return null;
    const data = await load('F-C0032-001',{locationName:county});
    const loc = data?.location?.find(x=>norm(x.locationName)===norm(county));
    const summary = forecast(loc,intent);
    return summary && {...summary,area:county,detail:'氣象署縣市預報（12 小時區間）'};
  };
  if (intent!=='now') return target();
  const [obs, prediction] = await Promise.all([load('O-A0003-001'),target()]);
  const match = stationFor(obs?.Station || [],county,district,lat,lon);
  if (!match) return prediction && {...prediction,forecastOnly:true};
  const {s,at} = match, o = s.WeatherElement, temp = Number(o.AirTemperature);
  const localForecast = district ? prediction : s.GeoInfo.TownName ? await target(s.GeoInfo.TownName) : null;
  const rain = numeric(o.Now?.Precipitation,0,5000);
  return {mode:'current',source:'cwa',area:county+(s.GeoInfo.TownName||''),
    detail:s.StationName+'站 '+new Date(at+8*H).toISOString().slice(11,16)+(rain==null?'':'，今日累積 '+rain+' mm'),
    currentTemp:temp,tempMin:temp,tempMax:temp,feelsMin:temp,feelsMax:temp,
    humidityAvg:numeric(o.RelativeHumidity,0,100),windSpeedAvg:numeric(o.WindSpeed,0,100),
    weatherText:o.Weather || '觀測',maxPop:localForecast?.maxPop ?? null};
}
