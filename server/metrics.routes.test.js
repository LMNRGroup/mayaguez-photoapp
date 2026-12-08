const fs=require('fs'),vm=require('vm'),assert=require('assert');
const source=fs.readFileSync(require('path').join(__dirname,'index.js'),'utf8');
const routes={};const events=[{eventId:'1',eventType:'visit',eventFamily:'public',timestamp:new Date('2026-11-17T04:00:00Z'),timestampUtc:'2026-11-17T04:00:00Z',serverSessionId:'a',sessionId:'x'}, {eventId:'2',eventType:'visit',eventFamily:'public',timestamp:new Date('2026-11-17T03:59:59Z'),timestampUtc:'2026-11-17T03:59:59Z',serverSessionId:'a',sessionId:'y'}];
const auth=()=>{};
const ctx={Date,Map,Set,console:{error(){}},metricsReport:require('./metrics'),readMetricsEvents:async()=>events,ensureAdminAuth:auth,app:{get(path,mw,fn){assert.equal(mw,auth);routes[path]=fn}},prDateToUtc:(s,h=0,m=0,sec=0,ms=0)=>{if(!/^\d{4}-\d{2}-\d{2}$/.test(s))return null;const [y,mo,d]=s.split('-').map(Number);return new Date(Date.UTC(y,mo-1,d,h+4,m,sec,ms))},buildMetricsTimeseries:()=>[]};
vm.createContext(ctx);
vm.runInContext(source.slice(source.indexOf("function prDateToUtc"),source.indexOf("function formatChartHourLabel")),ctx);
vm.runInContext(source.slice(source.indexOf('function getMetricsRangeDefinition'),source.indexOf('function buildMetricsTimeseries')),ctx);
vm.runInContext(source.slice(source.indexOf('async function getMetricsReportInput'),source.indexOf('// --------- PUBLIC GALLERY API')),ctx);
async function call(path,query){const res={headers:{},code:200,setHeader(k,v){this.headers[k]=v},status(code){this.code=code;return this},json(v){this.body=v;return this},send(v){this.body=v;return this}};await routes[path]({query},res);return res;}
(async()=>{
let r=await call('/admin/metrics/overview',{preset:'custom',startDate:'2026-11-17',endDate:'2026-11-17',eventSession:'a'});assert.equal(r.body.summary.visits,1);assert.equal(r.body.range.startUtc,'2026-11-17T04:00:00.000Z');assert.equal(r.body.range.endUtc,'2026-11-18T03:59:59.999Z');
r=await call('/admin/metrics/export',{kind:'events',preset:'custom',startDate:'2026-11-17',endDate:'2026-11-17',eventSession:'a'});assert.equal(r.body.split('\r\n').length,2);
r=await call('/admin/metrics/overview',{preset:'custom',startDate:'2026-02-30',endDate:'2026-03-02'});assert.equal(r.code,400);
ctx.readMetricsEvents=async()=>{throw Error('unavailable')};r=await call('/admin/metrics/overview',{preset:'24h'});assert.equal(r.code,503);assert(!r.body.summary);console.log('Route tests passed: PR midnight, session/export parity, invalid dates, unavailable data, auth middleware');
})().catch(e=>{console.error(e);process.exit(1)});

// Verify calendar presets include exactly N Puerto Rico dates, including today.
const RealDate = Date;
class FixedDate extends RealDate { constructor(...args) { super(...(args.length ? args : ['2026-12-08T03:30:00Z'])); } static now() { return new RealDate('2026-12-08T03:30:00Z').getTime(); } }
const rangeCtx={Date:FixedDate}; vm.createContext(rangeCtx);
vm.runInContext(source.slice(source.indexOf('function getMetricsRangeDefinition'),source.indexOf('function filterMetricsEventsByRange')),rangeCtx);
for (const [preset, start] of [['7d','2026-12-01T04:00:00.000Z'],['30d','2026-11-08T04:00:00.000Z']]) {
  assert.equal(rangeCtx.getMetricsRangeDefinition({preset}).startUtc.toISOString(),start);
}

// Verify manual reports require admin middleware and cron fails closed without a secret.
const reportRoutes={}; const cronCtx={process:{env:{}},app:{get(p,...handlers){reportRoutes[p]=handlers},post(p,...handlers){reportRoutes[p]=handlers}},ensureAdminAuth:auth,console};
vm.createContext(cronCtx);
vm.runInContext(source.slice(source.indexOf('function ensureCronAuth'),source.indexOf('// Read visitor information bound directly')),cronCtx);
assert.equal(reportRoutes['/session-report-now'][0],auth);
assert.equal(reportRoutes['/session-report-date'][0],auth);
let status; const denied={status(n){status=n;return this},json(){return this}};
cronCtx.ensureCronAuth({get:()=>''},denied,()=>{throw Error('must reject missing secret')}); assert.equal(status,401);
cronCtx.process.env.CRON_SECRET='test-secret'; let next=false;
cronCtx.ensureCronAuth({get:()=> 'Bearer wrong'},denied,()=>{throw Error('must reject incorrect secret')}); assert.equal(status,401);
cronCtx.ensureCronAuth({get:()=> 'Bearer test-secret'},denied,()=>{next=true}); assert(next);

// Health must report the saved template, and never invent a default on a failed read.
const healthRoutes={}; let savedSettings=null;
const healthCtx={Date,Boolean,String,Number,Object,console,adminSystemHealthCache:{value:null,expiresAt:0},ADMIN_SYSTEM_HEALTH_TTL_MS:0,SESSION_SHEET_ID:'sheet',PENDING_FOLDER_ID:'pending',APPROVED_FOLDER_ID:'approved',appEnabled:true,appSettings:{activeTemplateId:'stale'},readSettingsFromSheet:async()=>savedSettings,parseActiveTemplateSnapshot:s=>s||null,getTemplateById:async id=>id==='15'?{name:'Saved template'}:null,drive:{files:{get:async()=>({})}},sheets:{spreadsheets:{values:{get:async()=>({})}}},getFolderCountForHealth:async()=>1,ensureAdminAuth:auth,app:{get(p,mw,fn){assert.equal(mw,auth);healthRoutes[p]=fn}}};
vm.createContext(healthCtx);
vm.runInContext(source.slice(source.indexOf("app.get('/admin/system-health'"),source.indexOf("app.get('/admin/approved-list'")),healthCtx);
(async()=>{
  const res={json(v){this.body=v;return this},status(){return this}};
  await healthRoutes['/admin/system-health']({},res); assert.equal(res.body.health.settingsVerified,false); assert.equal(res.body.health.activeTemplateId,null); assert.equal(res.body.health.activeTemplateName,null); assert.equal(res.body.health.galleryDisplayLimit,null);
  savedSettings={settingsPatch:{activeTemplateId:'15',galleryDisplayLimit:'last10'},serverStatus:true};
  await healthRoutes['/admin/system-health']({},res); assert.equal(res.body.health.settingsVerified,true); assert.equal(res.body.health.activeTemplateId,'15'); assert.equal(res.body.health.activeTemplateName,'Saved template'); assert.equal(res.body.health.galleryDisplayLimit,'last10');
  savedSettings.settingsPatch.activeTemplateSnapshot={id:'15',name:'Snapshot template'};
  await healthRoutes['/admin/system-health']({},res); assert.equal(res.body.health.activeTemplateName,'Snapshot template');
  savedSettings={settingsPatch:{activeTemplateId:''},serverStatus:true};
  await healthRoutes['/admin/system-health']({},res); assert.equal(res.body.health.settingsVerified,true); assert.equal(res.body.health.activeTemplateId,''); assert.equal(res.body.health.activeTemplateName,'Default');
})().catch(e=>{console.error(e);process.exitCode=1});
