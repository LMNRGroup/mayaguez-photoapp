(() => {
  const local=['localhost','127.0.0.1','::1'].includes(location.hostname);
  const base=local?'http://127.0.0.1:18813/admin/trivia/':'https://mayaguez-photoapp.vercel.app/admin/trivia/';
  const frames=[document.getElementById('triviaDemoFrame'),document.getElementById('triviaDemoDisplay')];
  if(local){frames[0].dataset.src='http://localhost:18814/play';frames[1].dataset.src='http://localhost:18814/';}
  function sizePreviews(){for(const frame of frames){const box=frame.parentElement,w=Number(box.dataset.previewWidth),h=Number(box.dataset.previewHeight),scale=Math.min(box.clientWidth/w,box.clientHeight/h);if(!scale)continue;frame.style.width=w+'px';frame.style.height=h+'px';frame.style.transform=`translate(-50%,-50%) scale(${scale})`;}}
  const observer=new ResizeObserver(sizePreviews);frames.forEach(frame=>observer.observe(frame.parentElement));
  const status=document.getElementById('triviaDashboardStatus');
  async function get(path){const response=await fetch(base+path,{cache:'no-store',headers:{'x-admin-token':localStorage.getItem('lumi_admin_token_v1')||''}});const body=await response.json();if(!response.ok||!body.ok)throw new Error('Unable to load dashboard data.');return body.data;}
  async function load(){
    frames.forEach(frame=>{if(!frame.src)frame.src=frame.dataset.src;});sizePreviews();
    status.textContent='Loading dashboard…';
    const [report,banks]=await Promise.allSettled([get('report'),get('question-banks')]);
    if(report.status==='fulfilled' && report.value.summary){document.getElementById('triviaDashboardPlayers').textContent=report.value.summary.players;document.getElementById('triviaDashboardGames').textContent=report.value.summary.games;}
    if(banks.status==='fulfilled'){const active=banks.value.banks.find(bank=>bank.active);document.getElementById('triviaDashboardQuestions').textContent=active?active.name:'None';document.getElementById('triviaDashboardBank').textContent=active?`${active.questions.length} questions available`:'No active bank';}
    status.textContent=report.status==='rejected'||banks.status==='rejected'?'Some dashboard data is unavailable. Reopen Dashboard to retry.':'';
  }
  document.querySelector('[data-trivia-screen="overview"]').addEventListener('click',load);
  document.querySelectorAll('[data-trivia-screen]:not([data-trivia-screen="overview"]),[data-app-switch="photo"]').forEach(button=>button.addEventListener('click',()=>frames.forEach(frame=>frame.removeAttribute('src'))));
})();
