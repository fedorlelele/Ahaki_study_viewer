import assert from 'node:assert/strict';
import {test} from 'node:test';
import {readFile} from 'node:fs/promises';
import {JSDOM} from 'jsdom';
import {answerLabel, answerNote, correctChoices, defaultShortcuts, isCorrect, keyChord,
  search, searchIndex, sharedQuestionSerials, shortcutError, solutionText, subjectBrowseChoices, validateSnapshot} from '../renderer/study-core.mjs';

const a = {serial:'A01-001', exam_type:'あん摩', exam_session:1, subject:'医療概論',
  case_text:'症例：朝に来院', stem:'多いのはどれか。', choices:['甲','乙','丙','丁'],
  answer_index:1, answer_indices:[1], answer_variants:{default:[2,3],braille:[1]},
  answer_notes:['通常の注記','点字問題の注記'], tags:['呼吸'], subtopics:['現代の医療'], explanation_latest:'学習用の解説。'};
const b = {serial:'B33-141', exam_type:'はり師', exam_session:33, subject:'総合問題',
  stem:'関節リウマチ', choices:['朝','昼'], answer_indices:[], answer_none:true, tags:['呼吸器']};
const dataset = {manifest:{generated_at:'2026-10-16',total:2},questions:[a,b]};
const sharedURL = 'https://fedorlelele.github.io/Ahaki_study_viewer/web_app/?q=B33-141%2CB99-999%2CA01-001%2CB33-141&rseed=2868542852';

test('normal booklet, multiple answers, all-credit and invalid records', () => {
  assert.equal(validateSnapshot(dataset).length, 2);
  assert.deepEqual(correctChoices(a), [2,3]);
  assert.equal(isCorrect(a, 1), false);
  assert.equal(isCorrect(a, 2), true);
  assert.equal(isCorrect(a, 3), true);
  assert.equal(answerNote(a), '通常の注記');
  assert.match(solutionText(a), /正答 2・3/);
  assert.equal(answerLabel(b), 'なし（全員正解）');
  assert.equal(isCorrect(b, 2), true);
  assert.equal(isCorrect(b, 3), false);
  assert.throws(() => validateSnapshot({...dataset,questions:[a,a]}));
  assert.throws(() => validateSnapshot({...dataset,questions:[{...a,answer_variants:{default:[5]}},b]}));
});

test('fullwidth, serial shortcuts, exact tags, AND/OR and filters match Mac search', () => {
  const index = searchIndex([a,b]);
  const ids = criteria => search(index,criteria).map(q => q.serial);
  assert.deepEqual(ids({query:'Ａ１００１'}), ['A01-001']);
  assert.deepEqual(ids({query:'Ｂ３３－１４１'}), ['B33-141']);
  assert.deepEqual(ids({query:'＃呼吸'}), ['A01-001']);
  assert.deepEqual(ids({query:'朝 甲'}), ['A01-001']);
  assert.deepEqual(ids({query:'現代、リウマチ'}), ['A01-001','B33-141']);
  assert.deepEqual(ids({exam:'はり師',subject:'総合問題',session:'33'}), ['B33-141']);
  assert.deepEqual(ids({subject:'医療概論',session:33}), []);
  assert.deepEqual(ids({subtopic:'現代の医療'}), ['A01-001']);
  assert.deepEqual(ids({subtopic:'現代'}), []);
});

test('subject browser counts distinct questions and only offers matching exams', () => {
  const other = {...b, subject:a.subject, subtopics:['体温','体温'], exam_type:'はり師・きゆう師'};
  const index = searchIndex([a, b, other]);
  assert.deepEqual(subjectBrowseChoices(index, []).map(item => [item.value,item.count]), [[a.subject,2],[b.subject,1]]);
  const topics = subjectBrowseChoices(index, [a.subject]);
  assert.equal(topics[0].value, ''); assert.equal(topics[0].count, 2);
  assert.equal(topics.find(item => item.value === '体温').count, 1);
  assert.deepEqual(subjectBrowseChoices(index, [a.subject, '体温']), [
    {value:other.exam_type, label:'鍼灸（はり師・きゅう師）', count:1}
  ]);
  assert.equal(subjectBrowseChoices(index, [a.subject, ''])[0].count, 2);
  assert.deepEqual(subjectBrowseChoices(index, [b.subject]).map(item => item.value), ['']);
  assert.deepEqual(subjectBrowseChoices(index, [a.subject, '存在しない小項目']), []);
});

test('shared ASV links use q order with or without a seed, omit absent IDs and keep the first duplicate', () => {
  const index = searchIndex([a,b]);
  const ids = (query, filters) => search(index,{query, ...filters}).map(q => q.serial);
  assert.deepEqual(ids(sharedURL), [b.serial, a.serial]);
  assert.deepEqual(ids(sharedURL.split('&')[0]), [b.serial, a.serial]);
  assert.deepEqual(ids(sharedURL.replace('&','\\&')), [b.serial, a.serial]);
  assert.deepEqual(ids(sharedURL,{subtopic:'現代の医療'}), [a.serial]);
  assert.deepEqual(ids('B33-141,A01-001'), [a.serial,b.serial]);
  for (const url of [sharedURL.replace('fedorlelele.github.io','example.org'),
    sharedURL.replace('web_app/', 'other/'), sharedURL.replace('B33-141','keyword')]) {
    assert.equal(sharedQuestionSerials(url), null);
  }
});

test('JIS and US plus shortcuts share a chord, editing and IME commands are protected', () => {
  for (const key of ['+','=']) assert.equal(keyChord({key,ctrlKey:true,shiftKey:key==='+'}), 'Ctrl++');
  assert.equal(keyChord({key:'Add',code:'NumpadAdd',ctrlKey:true}), 'Ctrl++');
  assert.equal(keyChord({key:'A',ctrlKey:true,shiftKey:true}), 'Ctrl+Shift+A');
  assert.equal(keyChord({key:'f',ctrlKey:true,keyCode:229}), '');
  assert.match(shortcutError('search','Ctrl+C',defaultShortcuts), /標準操作/);
  assert.match(shortcutError('search','Ctrl+J',defaultShortcuts), /検索結果/);
  assert.equal(shortcutError('search','Ctrl+Alt+K',defaultShortcuts), '');
});

test('study renderer searches, grades, retries, navigates with keyboard and uses settings', async t => {
  const dom = new JSDOM(await readFile(new URL('../renderer/index.html',import.meta.url),'utf8'), {url:'https://asv.test/'});
  const w = dom.window, d = w.document;
  const $ = id => d.getElementById(id);
  w.HTMLDialogElement.prototype.showModal=function(){ this.open=true; };
  w.HTMLDialogElement.prototype.close=function(){ this.open=false; this.dispatchEvent(new w.Event('close')); };
  const spoken = [];
  let speechStops = 0;
  const revealed = [];
  for (const id of ['case','stem']) $(id).scrollIntoView = options => revealed.push([id, options.block]);
  const update = {status:'current',message:'最新版を使用中です。'};
  let remoteSnapshot = null, updateChecks = 0;
  let runMenu, menuState;
  w.asv = {home:async()=>dataset,
    menu:{subscribe(fn){runMenu=fn;},update:async state=>{menuState=state;}},
    speech:{speak:async x=>spoken.push(x),stop:async()=>{ speechStops++; },voices:async()=>[],
    dictionary:async()=>({count:0}),importDictionary:async()=>({count:3})},
    syncQuestions:async()=>({snapshot:remoteSnapshot,syncedAt:'2026-11-27T01:00:00Z'}),
    updates:{subscribe(){},status:async()=>({status:'idle'}),check:async()=>{updateChecks++; return update;}}};
  const names = ['window','document','localStorage','Option','CustomEvent'];
  for(const name of names){
    const previous = Object.getOwnPropertyDescriptor(globalThis,name);
    Object.defineProperty(globalThis,name,{configurable:true,value:w[name]});
    t.after(()=>{ if (previous) Object.defineProperty(globalThis,name,previous); else delete globalThis[name]; });
  }
  t.after(()=>dom.window.close());
  await import('../renderer/study.js');
  const key = (target,key,options={}) => target.dispatchEvent(new w.KeyboardEvent('keydown',{key,bubbles:true,cancelable:true,...options}));
  const change = (id,value) => { $(id).value=value; $(id).dispatchEvent(new w.Event('change')); };
  assert.equal($('serial').textContent,'A01-001');
  assert.equal($('results').children.length,2);
  assert.ok(menuState.enabled.includes('choice1') && !menuState.enabled.includes('prev'));
  runMenu('search');
  runMenu('settings');
  await Promise.resolve();
  assert.ok($('settings').open && !menuState.enabled.includes('next'));
  runMenu('next');
  assert.equal($('serial').textContent,'A01-001');
  $('settings-close').click();
  assert.equal(d.activeElement.id,'search');
  runMenu('updates');
  await Promise.resolve();
  assert.ok($('settings').open);
  assert.equal(updateChecks,1);
  assert.equal(d.activeElement.id,'update-state');
  assert.equal($('update-state').textContent,update.message);
  $('settings-close').click();
  assert.equal(d.activeElement.id,'search');
  const composition = new w.InputEvent('beforeinput', {bubbles:true, cancelable:true, inputType:'insertText'});
  assert.equal($('stem').dispatchEvent(composition), false);
  $('stem').value = '変換中の入力';
  $('stem').dispatchEvent(new w.InputEvent('input', {bubbles:true, inputType:'insertCompositionText'}));
  assert.equal($('stem').value, a.stem);
  assert.deepEqual([...$('choices').children].map(button=>button.getAttribute('aria-label')),
    ['選択肢1　甲','選択肢2　乙','選択肢3　丙','選択肢4　丁']);
  assert.equal($('choices').querySelector('[title], [aria-keyshortcuts]'), null);
  $('read').click();
  assert.match(spoken.at(-1).text,/選択肢1　甲\n選択肢2　乙/);
  key(w,'3',{ctrlKey:true});
  assert.equal($('choices').querySelector('[data-choice="3"]').getAttribute('aria-label'),'選択肢3　丙　あなたの回答');
  assert.equal(speechStops,1);
  assert.ok(menuState.enabled.includes('retry') && !menuState.enabled.includes('choice1'));
  assert.equal(d.activeElement.id,'feedback'); assert.equal($('feedback').textContent,'正解');
  assert.equal($('key-answer').value, '正答　2・3');
  assert.equal($('answer-note').value, '通常の注記');
  assert.equal($('answer-note').hidden, false);
  assert.equal(JSON.parse(w.localStorage.getItem('asv.windows.answer-history.v2')).choices[a.serial],3);
  $('read').click(); assert.match(spoken.at(-1).text,/正答 2・3/);
  $('retry').click(); assert.equal(d.activeElement.dataset.choice,'1'); assert.ok($('solution').hidden);
  key(w,'j',{ctrlKey:true}); key(d.activeElement,'ArrowDown');
  assert.equal($('serial').textContent,'B33-141'); assert.equal(d.activeElement.getAttribute('aria-selected'),'true');
  assert.deepEqual(revealed,[]);
  key(d.activeElement,'Enter'); assert.equal(d.activeElement.id,'stem');
  $('prev').focus(); $('prev').click();
  assert.equal($('serial').textContent,a.serial); assert.equal(d.activeElement.id,'case');
  key(d.activeElement,']',{ctrlKey:true});
  assert.equal($('serial').textContent,b.serial); assert.equal(d.activeElement.id,'stem');
  assert.deepEqual(revealed,[['stem','start'],['case','start'],['stem','start']]);
  change('subject','医療概論'); assert.equal($('serial').textContent,'A01-001');
  change('subtopic','現代の医療'); assert.equal($('filter-count').textContent,'（2）');
  change('subject','総合問題'); assert.equal($('subtopic').value,''); assert.equal($('subtopic').options.length,1);
  change('subject',''); change('subtopic','現代の医療'); assert.equal($('serial').textContent,a.serial);
  change('subject','医療概論'); assert.equal($('subtopic').value,'現代の医療');
  change('session','1'); change('exam','あん摩');
  $('search').value = sharedURL;
  $('search').dispatchEvent(new w.Event('input'));
  await new Promise(resolve => setTimeout(resolve,150));
  assert.equal($('serial').textContent,b.serial);
  assert.equal($('filter-count').textContent,''); assert.equal($('results').children.length,2);
  change('subtopic','現代の医療');
  assert.equal($('serial').textContent,a.serial); assert.equal($('results').children.length,1);
  $('reset-filters').click();
  change('subject','医療概論');
  $('search').value = '#呼吸器'; $('session').dispatchEvent(new w.Event('change'));
  assert.ok($('problem').hidden); assert.equal($('result-count').textContent,'0 件の問題');
  $('reset-filters').click(); assert.equal($('results').children.length,2);
  let context; w.addEventListener('asv:chat',e=>{context=e.detail.context;});
  $('read').click();
  const stopsBeforeChat = speechStops;
  key(w,'a',{ctrlKey:true,shiftKey:true}); assert.equal($('chat-panel').hidden,false); assert.match(context,/正答 2・3/);
  assert.equal(speechStops,stopsBeforeChat + 1);
  assert.ok($('lookup').hidden, 'compact window makes space for the chat');
  w.dispatchEvent(new w.CustomEvent('asv:close-chat')); assert.equal(d.activeElement.id,'ask');
  assert.equal($('lookup').hidden,false);
  key(w,'+',{ctrlKey:true,shiftKey:true}); assert.equal($('size').value,'22');
  $('settings-open').click(); change('theme','dark'); change('size','40');
  assert.equal(d.documentElement.dataset.theme,'dark'); assert.ok($('larger').disabled);
  $('shortcut-list').querySelector('[data-action=search]').click(); key(w,'k',{ctrlKey:true,altKey:true});
  $('shortcut-list').querySelector('[data-action=choice2]').click(); key(w,'8',{ctrlKey:true});
  $('settings-close').click(); key(w,'k',{ctrlKey:true,altKey:true}); assert.equal(d.activeElement.id,'search');
  assert.equal(JSON.parse(w.localStorage.getItem('asv.windows.preferences.v1')).shortcuts.search,'Ctrl+Alt+K');
  assert.equal(menuState.shortcuts.search,'Ctrl+Alt+K');
  $('keys-enabled').checked=false; $('keys-enabled').dispatchEvent(new w.Event('change'));
  assert.equal(menuState.shortcuts.search,undefined);
  runMenu('results');
  assert.equal(d.activeElement.getAttribute('role'),'option');
  $('keys-enabled').checked=true; $('keys-enabled').dispatchEvent(new w.Event('change'));
  change('subject','医療概論');
  change('subtopic','現代の医療');
  $('stem').focus();
  $('stem').setSelectionRange(2,3);
  remoteSnapshot = {...dataset,questions:[{...a,stem:'新しい問題文。', subtopics:['医学と社会']},b]};
  w.dispatchEvent(new w.Event('online'));
  await new Promise(resolve => setImmediate(resolve));
  assert.equal($('serial').textContent,a.serial);
  assert.equal($('subject').value,'医療概論');
  assert.equal($('subtopic').value,'');
  assert.deepEqual([...$('subtopic').options].map(option => option.value), ['', '医学と社会']);
  assert.equal(d.activeElement.id,'stem');
  assert.deepEqual([$('stem').selectionStart,$('stem').selectionEnd],[2,3]);
  assert.equal($('stem').value,'新しい問題文。');
  $('choices').querySelector('[data-choice="2"]').focus();
  await $('sync-questions').onclick();
  assert.equal(d.activeElement.dataset.choice,'2');
  assert.equal(d.activeElement.hasAttribute('title'), false);
  key(w,'8',{ctrlKey:true});
  assert.equal($('choices').querySelector('.selected').getAttribute('aria-label'),'選択肢2　乙　あなたの回答');
});
