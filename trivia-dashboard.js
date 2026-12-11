(() => {
  const base='https://mayaguez-photoapp.vercel.app/admin/trivia/';
  const frame=document.getElementById('triviaDemoFrame');
  const status=document.getElementById('triviaDashboardStatus');
  async function get(path){const response=await fetch(base+path,{cache:'no-store',headers:{'x-admin-token':localStorage.getItem('lumi_admin_token_v1')||''}});const body=await response.json();if(!response.ok||!body.ok)throw new Error('Unable to load dashboard data.');return body.data;}
  async function load(){
    if(!frame.src)frame.src=frame.dataset.src;
    status.textContent='Loading dashboard…';
    const [report,banks]=await Promise.allSettled([get('report'),get('question-banks')]);
    if(report.status==='fulfilled' && report.value.summary){document.getElementById('triviaDashboardPlayers').textContent=report.value.summary.players;document.getElementById('triviaDashboardGames').textContent=report.value.summary.games;}
    if(banks.status==='fulfilled'){const active=banks.value.banks.find(bank=>bank.active);document.getElementById('triviaDashboardQuestions').textContent=active?active.questions.length:'0';document.getElementById('triviaDashboardBank').textContent=active?active.name:'No active bank';}
    status.textContent=report.status==='rejected'||banks.status==='rejected'?'Some dashboard data is unavailable. Reopen Dashboard to retry.':'';
  }
  document.querySelector('[data-trivia-screen="overview"]').addEventListener('click',load);
  document.querySelectorAll('[data-trivia-screen]:not([data-trivia-screen="overview"]),[data-app-switch="photo"]').forEach(button=>button.addEventListener('click',()=>frame.removeAttribute('src')));
})();
