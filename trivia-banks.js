(() => {
  const endpoint = ['localhost','127.0.0.1','::1'].includes(location.hostname) ? 'http://127.0.0.1:18813/admin/trivia/question-banks' : 'https://mayaguez-photoapp.vercel.app/admin/trivia/question-banks';
  const list = document.getElementById('questionBankList');
  const status = document.getElementById('questionBankStatus');
  const pageLabel = document.getElementById('questionPage');
  const prev = document.getElementById('questionPrev');
  const next = document.getElementById('questionNext');
  const pagination = pageLabel.parentElement;
  let state = null, selected = null, page = 0, slots = 10;
  const drafts = new Map();
  const draftKey = (bankId,index) => `${bankId}:${index}`;
  const el = (tag, cls, value) => { const e = document.createElement(tag); if (cls) e.className = cls; if (value !== undefined) e.textContent = value; return e; };
  const button = (text, action, cls = 'trivia-demo-btn') => { const b = el('button',cls,text); b.type = 'button'; b.addEventListener('click',action); return b; };
  async function request(query = '', data) {
    const token = localStorage.getItem('lumi_admin_token_v1');
    const response = await fetch(endpoint + query, {method:data ? 'POST' : 'GET',cache:'no-store',headers:{'x-admin-token':token || '',...(data ? {'Content-Type':'application/json'} : {})},...(data ? {body:JSON.stringify(data)} : {})});
    const body = await response.json();
    if (!response.ok || !body.ok) throw new Error(body.message || body.error || 'Unable to load question banks.');
    return body.data;
  }
  async function post(data) { return (await request('',data)).result; }
  async function load() { try {
    const {banks} = await request();
    const loaded = banks.map(bank => ({...bank,questions:bank.questions.map(row=>({questionId:String(row[0]),prompt:row[2] || '',choices:{A:row[3] || '',B:row[4] || '',C:row[5] || '',D:row[6] || ''},correctChoice:row[7] || 'A',row}))}));
    state={banks:loaded,activeId:loaded.find(bank=>bank.active)?.id || null}; render();
  } catch (error) { status.textContent=error.message || 'Could not load question banks.'; } }
  function render() {
    list.replaceChildren(); pagination.hidden = !selected;
    if (!selected) {
      status.textContent = `${state.banks.length} of 5 question banks`;
      for (const bank of state.banks) {
        const row=el('div','question-item'), header=el('div','question-editor-actions'); header.style.padding='1rem';
        const label=el('div'); label.append(el('strong','',bank.name),el('div','question-editor-note',`${bank.questions.length} questions${state.activeId === bank.id ? ' · IN USE' : ''}`));
        const actions=el('div','question-editor-actions');
        actions.append(button('OPEN',()=>{selected=bank.id;page=0;slots=Math.max(10,bank.questions.length);render();}));
        if (state.activeId!==bank.id) actions.append(button('USE',async()=>{try{await post({action:'activate',bankId:bank.id});await load();}catch(e){await window.triviaDialogs.alert(e.message,{title:'Question Bank',tone:'error'});}}));
        actions.append(button('DELETE',async()=>{if(!await window.triviaDialogs.confirm(`Delete ${bank.name}? This data may not be recoverable.`,{title:'Delete Question Bank',tone:'error',confirmLabel:'Delete',confirmStyle:'danger'}))return;const password=await window.triviaDialogs.prompt('Enter your admin password to confirm.',{title:'Confirm Deletion',type:'password',confirmLabel:'Continue'});if(typeof password!=='string'||!password)return;try{await post({action:'delete',bankId:bank.id,password});await load();}catch(e){await window.triviaDialogs.alert(e.message,{title:'Question Bank',tone:'error'});}}));
        header.append(label,actions);row.append(header);list.append(row);
      }
      const create=button('CREATE QUESTION BANK',async()=>{const name=await window.triviaDialogs.prompt('Give your new question bank a name.',{title:'Create Question Bank',placeholder:'Enter a name',confirmLabel:'Create Bank'});if(typeof name!=='string')return;if(!name.trim()){await window.triviaDialogs.alert('Enter a name to create a question bank.',{title:'Name Required'});return;}try{const bank=await post({action:'create',name:name.trim()});selected=bank.id;page=0;slots=10;await load();}catch(e){await window.triviaDialogs.alert(e.message,{title:'Question Bank',tone:'error'});}},'btn-primary question-save');
      create.disabled=state.banks.length>=5;list.append(create);return;
    }
    const bank=state.banks.find(item=>item.id===selected);if(!bank){selected=null;render();return;}
    status.textContent=`${bank.name} · ${bank.questions.length} saved questions${state.activeId===bank.id?' · IN USE':''}`;
    list.append(button('← ALL QUESTION BANKS',()=>{selected=null;render();}));
    const saveBank=button('SAVE QUESTION BANK',async()=>{
      const pending=[...drafts.entries()].filter(([key])=>key.startsWith(`${bank.id}:`));
      if(!pending.length){await window.triviaDialogs.alert('There are no unsaved changes.',{title:'Question Bank'});return;}
      const incomplete=pending.find(([,q])=>!q.prompt.trim() || ['A','B','C','D'].some(letter=>!q.choices[letter].trim()) || !/^[ABCD]$/.test(q.correctChoice));
      if(incomplete){await window.triviaDialogs.alert(`Complete question ${Number(incomplete[0].slice(bank.id.length+1))+1}, all four answers, and select one correct answer. Your drafts are still here.`,{title:'Complete Question'});return;}
      saveBank.disabled=true;
      try{for(const [key,q] of pending){await saveDraft(bank,Number(key.slice(bank.id.length+1)),q);drafts.delete(key);}render();await window.triviaDialogs.alert('Your questions have been saved.',{title:'Question Bank',tone:'success'});}
      catch(e){await window.triviaDialogs.alert(e.message || 'Could not save the question bank. Unsaved questions remain available.',{title:'Question Bank',tone:'error'});}
      finally{saveBank.disabled=false;}
    },'btn-primary question-save');
    list.append(saveBank);
    const count=Math.min(100,Math.max(slots,bank.questions.length));
    pageLabel.textContent=`Page ${page+1} of ${Math.max(1,Math.ceil(count/10))}`;
    prev.disabled=page===0;next.disabled=(page+1)*10>=count;
    for(let index=page*10;index<Math.min((page+1)*10,count);index++){
      const key=draftKey(bank.id,index);
      const q=drafts.get(key) || bank.questions[index] || {questionId:crypto.randomUUID(),prompt:'',choices:{A:'',B:'',C:'',D:''},correctChoice:''};
      const details=el('details','question-item'), summary=el('summary');
      const title=el('span','question-summary',q.prompt || 'New question');summary.append(el('span','question-number',String(index+1).padStart(2,'0')),title,el('span','question-chevron','⌄'));details.append(summary);
      const form=el('form','question-editor'), label=el('label','field-label','QUESTION'), promptInput=el('textarea');promptInput.required=true;promptInput.maxLength=1000;promptInput.value=q.prompt;label.append(promptInput);form.append(label,el('div','question-editor-note',/^[ABCD]$/.test(q.correctChoice) || !q.correctChoice ? 'Select one correct answer.' : 'This question previously had multiple correct answers. Select one before saving.'));
      const fields={};
      const remember=()=>{q.prompt=promptInput.value;q.choices=Object.fromEntries(['A','B','C','D'].map(letter=>[letter,fields[letter].value]));q.correctChoice=form.querySelector('input[type=radio]:checked')?.value || '';drafts.set(key,q);title.textContent=q.prompt || 'New question';};
      promptInput.addEventListener('input',remember);
      for(const letter of ['A','B','C','D']){const row=el('label','question-answer'),radio=document.createElement('input'),input=document.createElement('input');radio.type='radio';radio.name=`answer-${index}`;radio.value=letter;radio.checked=q.correctChoice===letter;radio.setAttribute('aria-label',`Mark answer ${letter} correct`);radio.addEventListener('change',remember);input.type='text';input.required=true;input.maxLength=500;input.value=q.choices[letter];input.addEventListener('input',remember);fields[letter]=input;row.append(radio,el('span','',letter),input);form.append(row);}
      const footer=el('div','question-editor-actions'),message=el('span','question-message'),save=el('button','btn-primary question-save','SAVE QUESTION');save.type='submit';footer.append(message,save);form.append(footer);
      form.addEventListener('submit',async event=>{event.preventDefault();remember();if(!/^[ABCD]$/.test(q.correctChoice)){message.textContent='Select one correct answer.';return;}save.disabled=true;message.textContent='Saving…';try{await saveDraft(bank,index,q);drafts.delete(key);status.textContent=`${bank.name} · ${bank.questions.filter(Boolean).length} saved questions${state.activeId===bank.id?' · IN USE':''}`;message.textContent='Saved';}catch(e){message.textContent=e.message;}finally{save.disabled=false;}});
      details.append(form);list.append(details);
    }
    if(count<100)list.append(button('ADD MORE QUESTIONS',()=>{slots=Math.min(100,count+10);page=Math.floor(count/10);render();}));
  }
  async function saveDraft(bank,index,q){const row=Array.from({length:14},(_,i)=>String(q.row?.[i] ?? ''));row[0]=q.questionId;row[1]=row[1] || q.questionId;row[2]=q.prompt.trim();['A','B','C','D'].forEach((letter,i)=>row[3+i]=q.choices[letter].trim());row[7]=q.correctChoice;row[11]=row[11] || 'TRUE';await post({action:'save',bankId:bank.id,row});q.row=row;bank.questions[index]=q;}
  prev.addEventListener('click',()=>{if(page>0){page--;render();}});next.addEventListener('click',()=>{page++;render();});
  document.querySelector('[data-trivia-screen="questions"]').addEventListener('click',load);
})();
