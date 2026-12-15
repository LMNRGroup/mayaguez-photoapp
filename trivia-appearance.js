(() => {
  const local=['localhost','127.0.0.1','::1'].includes(location.hostname);
  const endpoint=local?'http://127.0.0.1:18813/admin/trivia/appearance':'https://mayaguez-photoapp.vercel.app/admin/trivia/appearance';
  const gameOrigin=local?'http://localhost:18814':'https://triviamm.luminarapps.com';
  const defaults={start:'#214c24',end:'#132d16',accent:'#f8c14e',titleTop:'MAYAGUEZ',titleBottom:'TRIVIA'};
  const controls={start:document.getElementById('themeStart'),end:document.getElementById('themeEnd'),accent:document.getElementById('themeAccent'),titleTop:document.getElementById('titleTop'),titleBottom:document.getElementById('titleBottom')};
  const frames=[document.getElementById('appearanceFrame'),document.getElementById('appearanceDisplayFrame')],save=document.getElementById('saveAppearance'),status=document.getElementById('appearanceStatus');
  if(local){frames[0].dataset.src=gameOrigin+'/play';frames[1].dataset.src=gameOrigin+'/';}
  let saved={...defaults},draft={...defaults},loaded=false;
  async function request(data){const token=localStorage.getItem('lumi_admin_token_v1');const response=await fetch(endpoint,{method:data?'POST':'GET',cache:'no-store',headers:{'x-admin-token':token||'',...(data?{'Content-Type':'application/json'}:{})},...(data?{body:JSON.stringify(data)}:{})});const body=await response.json();if(!response.ok||!body.ok)throw new Error(body.message||'Appearance unavailable');return body.data.appearance;}
  function send(){frames.forEach(frame=>frame.contentWindow?.postMessage({type:'luminar-preview-theme',...draft},gameOrigin));}
  function sizePreviews(){for(const frame of frames){const box=frame.parentElement,w=Number(box.dataset.previewWidth),h=Number(box.dataset.previewHeight),scale=Math.min(box.clientWidth/w,box.clientHeight/h);if(!scale)continue;frame.style.width=w+'px';frame.style.height=h+'px';frame.style.transform=`translate(-50%,-50%) scale(${scale})`;}}
  const resizeObserver=new ResizeObserver(sizePreviews);frames.forEach(frame=>resizeObserver.observe(frame.parentElement));
  function sync(){for(const [key,input] of Object.entries(controls)){input.value=draft[key];const label=document.getElementById(input.id+'Value');if(label)label.textContent=draft[key].toUpperCase();}document.getElementById('gradientSwatch').style.background=`linear-gradient(135deg,${draft.start},${draft.end})`;const valid=draft.titleTop.trim()&&draft.titleBottom.trim();const dirty=JSON.stringify(saved)!==JSON.stringify(draft);save.disabled=!loaded||!valid||!dirty;status.textContent=!loaded?'Loading…':!valid?'Enter both title lines':dirty?'Unsaved changes':'Saved';send();}
  async function load(){try{saved=await request();draft={...saved};loaded=true;sync();}catch(error){status.textContent=error.message;}}
  for(const [key,input] of Object.entries(controls))input.addEventListener('input',()=>{draft[key]=input.value;sync();});
  save.addEventListener('click',async()=>{save.disabled=true;status.textContent='Saving…';try{saved=await request(draft);draft={...saved};sync();status.textContent='Saved and live';}catch(error){status.textContent=error.message;save.disabled=false;}});
  document.querySelector('[data-trivia-screen="appearance"]').addEventListener('click',()=>{frames.forEach(frame=>{if(!frame.src)frame.src=frame.dataset.src;});sizePreviews();if(!loaded)load();});
  document.getElementById('resetAppearance').addEventListener('click',()=>{draft={...defaults};sync();});
  frames.forEach(frame=>frame.addEventListener('load',send));
  window.addEventListener('message',event=>{if(event.origin===gameOrigin&&event.data?.type==='luminar-preview-ready'&&frames.some(frame=>event.source===frame.contentWindow))send();});
})();
