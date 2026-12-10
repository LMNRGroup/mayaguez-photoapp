(() => {
  const endpoint='https://mayaguez-photoapp.vercel.app/admin/trivia/appearance';
  const gameOrigin='https://triviamm.luminarapps.com';
  const defaults={start:'#214c24',end:'#132d16',accent:'#f8c14e',titleTop:'MAYAGUEZ',titleBottom:'TRIVIA'};
  const controls={start:document.getElementById('themeStart'),end:document.getElementById('themeEnd'),accent:document.getElementById('themeAccent'),titleTop:document.getElementById('titleTop'),titleBottom:document.getElementById('titleBottom')};
  const frame=document.getElementById('appearanceFrame'),save=document.getElementById('saveAppearance'),status=document.getElementById('appearanceStatus');
  let saved={...defaults},draft={...defaults},loaded=false;
  async function request(data){const token=localStorage.getItem('lumi_admin_token_v1');const response=await fetch(endpoint,{method:data?'POST':'GET',cache:'no-store',headers:{'x-admin-token':token||'',...(data?{'Content-Type':'application/json'}:{})},...(data?{body:JSON.stringify(data)}:{})});const body=await response.json();if(!response.ok||!body.ok)throw new Error(body.message||'Appearance unavailable');return body.data.appearance;}
  function send(){frame.contentWindow?.postMessage({type:'luminar-preview-theme',...draft},gameOrigin);}
  function sync(){for(const [key,input] of Object.entries(controls)){input.value=draft[key];const label=document.getElementById(input.id+'Value');if(label)label.textContent=draft[key].toUpperCase();}document.getElementById('gradientSwatch').style.background=`linear-gradient(135deg,${draft.start},${draft.end})`;const valid=draft.titleTop.trim()&&draft.titleBottom.trim();const dirty=JSON.stringify(saved)!==JSON.stringify(draft);save.disabled=!loaded||!valid||!dirty;status.textContent=!loaded?'Loading…':!valid?'Enter both title lines':dirty?'Unsaved changes':'Saved';send();}
  async function load(){try{saved=await request();draft={...saved};loaded=true;sync();}catch(error){status.textContent=error.message;}}
  for(const [key,input] of Object.entries(controls))input.addEventListener('input',()=>{draft[key]=input.value;sync();});
  save.addEventListener('click',async()=>{save.disabled=true;status.textContent='Saving…';try{saved=await request(draft);draft={...saved};sync();status.textContent='Saved and live';}catch(error){status.textContent=error.message;save.disabled=false;}});
  document.querySelector('[data-trivia-screen="appearance"]').addEventListener('click',()=>{if(!frame.src)frame.src=frame.dataset.src;if(!loaded)load();});
  document.querySelectorAll('[data-appearance-view]').forEach(button=>button.addEventListener('click',()=>{frame.src=button.dataset.appearanceView==='player'?gameOrigin+'/play':gameOrigin+'/';document.querySelectorAll('[data-appearance-view]').forEach(item=>item.classList.toggle('active',item===button));}));
  document.getElementById('resetAppearance').addEventListener('click',()=>{draft={...defaults};sync();});
  frame.addEventListener('load',send);
  window.addEventListener('message',event=>{if(event.origin===gameOrigin&&event.data?.type==='luminar-preview-ready'&&event.source===frame.contentWindow)send();});
})();
