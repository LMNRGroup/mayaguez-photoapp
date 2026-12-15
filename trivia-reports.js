(() => {
  const endpoint = ['localhost','127.0.0.1','::1'].includes(location.hostname) ? 'http://127.0.0.1:18813/admin/trivia/report' : 'https://mayaguez-photoapp.vercel.app/admin/trivia/report';
  const preview = document.getElementById('triviaReportPreview');
  const status = document.getElementById('triviaReportStatus');
  const download = document.getElementById('triviaReportDownload');
  const email = document.getElementById('triviaReportEmail');
  let report = '';
  async function request(method) {
    const response = await fetch(endpoint, {method, cache:'no-store', headers:{'x-admin-token':localStorage.getItem('lumi_admin_token_v1') || ''}});
    const data = await response.json();
    if (!response.ok || !data.ok) throw new Error(data.message || 'Report unavailable. Please try again.');
    return data;
  }
  async function load() {
    report=''; download.disabled=true; email.disabled=true; preview.textContent='Loading current report…'; status.textContent='';
    try { const data=await request('GET'); report=data.data.reportText; if (!report) throw new Error('No report returned.'); preview.textContent=report; download.disabled=false; email.disabled=false; }
    catch (error) { preview.textContent=error.message; }
  }
  document.querySelector('[data-trivia-screen="reports"]').addEventListener('click', load);
  document.getElementById('triviaReportRetry').addEventListener('click', load);
  download.addEventListener('click', () => { if (!report) return; const url=URL.createObjectURL(new Blob([report], {type:'text/plain;charset=utf-8'})); const link=document.createElement('a'); link.href=url; link.download=`trivia_app_report_${new Date().toISOString().slice(0,10)}.txt`; link.click(); setTimeout(() => URL.revokeObjectURL(url), 1000); });
  email.addEventListener('click', async () => { email.disabled=true; status.textContent='Sending report…'; try { await request('POST'); status.textContent='Report generated and emailed.'; } catch (error) { status.textContent=error.message; } finally { email.disabled=false; } });
})();
