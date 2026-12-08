const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('fs'),vm=require('vm');
const source=fs.readFileSync(require('path').join(__dirname,'index.js'),'utf8');
function setup(templates, parent='bg') {
 const routes={};let trashed=false;
 const context={TEMPLATES_BG_FOLDER_ID:'bg',TEMPLATES_LOGO_FOLDER_ID:'logo',TEMPLATES_QR_FOLDER_ID:'qr',ensureAdminAuth(){},console:{error(){}},readTemplatesFromSheet:async()=>{if(templates instanceof Error)throw templates;return templates},drive:{files:{get:async()=>({data:{id:'asset',name:'asset.png',parents:[parent]}}),update:async()=>{trashed=true}}},app:{get(p,m,h){routes['GET '+p]=h},patch(p,m,h){routes['PATCH '+p]=h},delete(p,m,h){routes['DELETE '+p]=h}}};vm.createContext(context);vm.runInContext(source.slice(source.indexOf('const templateAssetFolders ='),source.indexOf("app.delete('/admin/templates/background-assets/:fileId'")),context);
 return {routes,trashed:()=>trashed};
}
async function invoke(h,body={}){const res={code:200,status(n){this.code=n;return this},json(v){this.body=v;return this}};await h({params:{type:'background',fileId:'asset'},body},res);return res;}
test('referenced asset requires confirmation naming every affected template',async()=>{const x=setup([{id:2,name:'One',isActive:true,data:{background:{value:'asset'}}},{id:3,name:'Two',isActive:true,data:{logos:[{value:'asset'}]}}]);const h=x.routes['DELETE /admin/asset-library/:type/:fileId'];assert.equal((await invoke(h)).code,409);assert.equal((await invoke(h,{confirmedTemplateIds:['2']})).code,409);assert.equal(x.trashed(),false);assert.equal((await invoke(h,{confirmedTemplateIds:['2','3']})).code,200);assert.equal(x.trashed(),true)});
test('deletion fails closed if template reference check fails or asset is outside its folder',async()=>{let x=setup(new Error('unavailable'));assert.equal((await invoke(x.routes['DELETE /admin/asset-library/:type/:fileId'])).code,503);assert.equal(x.trashed(),false);x=setup([], 'other');assert.equal((await invoke(x.routes['DELETE /admin/asset-library/:type/:fileId'])).code,404);assert.equal(x.trashed(),false)});
