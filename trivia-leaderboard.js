(() => {
  const local = ['localhost','127.0.0.1','::1'].includes(location.hostname);
  const endpoint = local ? 'http://127.0.0.1:18813/admin/trivia/leaderboard' : 'https://mayaguez-photoapp.vercel.app/admin/trivia/leaderboard';
  const bank = document.getElementById('triviaLeaderboardBank');
  const list = document.getElementById('triviaLeaderboardList');
  const status = document.getElementById('triviaLeaderboardStatus');
  let current = '';
  async function load() {
    status.textContent='Loading scoreboard…'; list.replaceChildren();
    try {
      const url = new URL(endpoint); if (current) url.searchParams.set('bankId', current);
      const response = await fetch(url, { cache:'no-store', headers:{'x-admin-token':localStorage.getItem('lumi_admin_token_v1') || ''} });
      const result = await response.json(); if (!response.ok || !result.ok) throw new Error(result.message || 'Scoreboard unavailable.');
      const data = result.data; current=data.bankId || ''; bank.replaceChildren();
      for (const item of data.banks) { const option=document.createElement('option'); option.value=item.id; option.textContent=item.name+(item.active?' · IN USE':''); option.selected=item.id===current; bank.append(option); }
      bank.disabled=!data.banks.length;
      for (const entry of data.entries) {
        const row=document.createElement('div'); row.className='leaderboard-row';
        const rank=document.createElement('span'); rank.className='leaderboard-rank'; rank.textContent=`#${entry.rank}`;
        const person=document.createElement('div'); person.className='leaderboard-name'; person.textContent=entry.playerName;
        if (entry.country) { const location=document.createElement('div'); location.className='leaderboard-detail'; location.textContent=entry.country; person.append(location); }
        const score=document.createElement('span'); score.className='leaderboard-score'; score.textContent=`${entry.lifetimePoints} pts`;
        const time=document.createElement('span'); time.className='leaderboard-time'; time.textContent=Number.isFinite(entry.averageResponseMs) ? `${(entry.averageResponseMs/1000).toFixed(2)}s avg` : 'Time unavailable';
        row.append(rank,person,score,time); list.append(row);
      }
      status.textContent=data.entries.length ? `Showing ${data.entries.length} ranked player${data.entries.length===1?'':'s'}${local?' · staging data':''}` : (data.bankId?'No scores for this question bank yet.':'No question bank is active.');
    } catch (error) { status.textContent=error.message || 'Scoreboard unavailable.'; }
  }
  bank.addEventListener('change',()=>{current=bank.value;load();});
  document.getElementById('triviaLeaderboardRefresh').addEventListener('click',load);
  document.getElementById('triviaLeaderboardReset').addEventListener('click',async event=>{
    const resetButton=event.currentTarget, bankId=bank.value, selected=bank.selectedOptions[0];
    if(!bankId || !selected) return;
    const name=selected.textContent.replace(/ · IN USE$/, '');
    const confirmation=await window.triviaDialogs.prompt(`Reset all leaderboard scores for "${name}"? This cannot be undone. Type RESET to confirm.`,{title:'Reset Scoreboard',tone:'error',placeholder:'Type RESET',confirmLabel:'Reset',type:'text'});
    if(confirmation === false || confirmation === null) return;
    if(confirmation !== 'RESET') { await window.triviaDialogs.alert('Type RESET exactly to reset the scoreboard.',{title:'Reset not confirmed',tone:'error'}); return; }
    resetButton.disabled=true;
    try {
      const response=await fetch(endpoint,{method:'POST',headers:{'Content-Type':'application/json','x-admin-token':localStorage.getItem('lumi_admin_token_v1') || ''},body:JSON.stringify({action:'reset',bankId,confirmation})});
      const result=await response.json();
      if(!response.ok || !result.ok) throw new Error(result.message || 'Could not reset the scoreboard.');
      current=bankId; await load();
      await window.triviaDialogs.alert(`The scoreboard for "${name}" has been reset.`,{title:'Scoreboard Reset',tone:'success'});
    } catch(error) { await window.triviaDialogs.alert(error.message || 'Could not reset the scoreboard.',{title:'Reset failed',tone:'error'}); }
    finally { resetButton.disabled=false; }
  });
  document.querySelector('[data-trivia-screen="leaderboard"]').addEventListener('click',()=>{current='';load();});
})();
