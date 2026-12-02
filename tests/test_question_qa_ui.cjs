const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const {JSDOM} = require('jsdom');

const html = fs.readFileSync('web_app/index.html', 'utf8');
function part(start, end) {
  const first = html.indexOf(start);
  const last = html.indexOf(end, first + start.length);
  assert.ok(first >= 0 && last >= 0);
  return html.slice(first, last);
}
const functions = part('      async function loadQaSerials()', '      function loadUserReadme()');
const model = part('      function formatQaModelName(model)', '\n      }') + '\n      }';
const panel = part('          const qaSection = document.createElement("section");', '          qaSection.addEventListener("asv:reload-qa",') +
  part('          qaSection.addEventListener("asv:reload-qa",', '          });') + '          });';
const button = part('          const communityQaBtn =', '          const schoolChatBtn =');
const serial = 'A01-001';
const prepared = {question:'教材の質問', answer:'教材の回答', order:1, focus:'仕組み'};
const archived = {id:'legacy', question:'Webの質問', answer:'Webの回答', model:'gemini-3.7-flash', view_count:5, like_count:2};
const shared = {id:'desktop-abc', question:'共有された質問', answer:'共有された回答'};
const ok = data => ({ok:true, json:async () => data});

function setup(t, {url = 'https://asv.example/index.html', local = [], handler} = {}) {
  const dom = new JSDOM('<body><main></main></body>', {url, runScripts:'outside-only'});
  const w = dom.window;
  t.after(() => w.close());
  const calls = [];
  const e = {prepared:[prepared], archived:[archived], shared:[shared], collection:'web-community',
    index:{serials:[serial],latest_by_serial:{[serial]:'2026-12-02'}}, state:{qaLiked:new Set(), qaViewed:new Set(),
      qaIndexGeneration:0,localQaLatestBySerial:{},pendingMaterial:null}};
  Object.assign(w, {AI_API_BASE:'https://worker.example', state:e.state, q:{serial,qa_list:local}, menuPanels:[],
    deepDiveEntry:w.document.createElement('button'), actions:w.document.createElement('div'),
    setActionButtonLabel:(btn, _icon, label) => { btn.textContent = label; },
    toggleMenuPanel:async (region, load) => {
      region.hidden = !region.hidden;
      region.toggleButton.setAttribute('aria-expanded',String(!region.hidden));
      if (!region.hidden) await load();
    },
    canUseTts:() => false, getQaLikeKey:(_serial, item) => item.id, getQaViewKey:(_serial, item) => item.id,
    renderMarkdownToElement:(elem, value) => { elem.textContent = value; },
    fetch:async (url, options) => {
      const path = new URL(url);
      calls.push({path, options});
      if (handler) {
        const result = handler(path, options);
        if (result) return result;
      }
      if (path.pathname === '/ai/question_beginner_qa') return ok({item:{items:e.prepared,updated_at:e.preparedDate}});
      if (path.pathname === '/ai/question_qa') return ok({items:e.archived});
      if (path.pathname === '/ai/question_qa_index') return ok(e.index);
      if (path.pathname === '/desktop-ai/qa') return ok({collection:e.collection,items:e.shared});
      if (path.pathname === '/ai/question_qa/view') return ok({});
      throw new Error('Unexpected request ' + path);
    }});
  w.eval(functions + model + panel + button + '\n window.qaPanel = {qaSection, loadQaItems, communityQaBtn, initCommunityQa, openLinkedStudyMaterial,loadQaSerials};');
  w.deepDiveEntry.setAttribute('aria-controls', 'deep-dive-'+serial);
  const api = w.qaPanel;
  w.document.body.append(w.actions,api.qaSection);
  const entries = () => [...api.qaSection.querySelectorAll('article')];
  const changed = id => w.dispatchEvent(new w.CustomEvent('asv:question-qa-changed', {detail:{serial:id}}));
  return {w, api, entries, e, calls, changed};
}

test('one anonymous panel presents prepared, archived and explicitly Web-shared Q&A with origin, question and answer labels', async t => {
  const {api,e,entries,calls} = setup(t, {local:[archived]});
  e.prepared = [{question:'後の教材の質問',answer:'後の教材の回答',order:2},prepared];
  await api.loadQaItems();
  assert.equal(api.qaSection.querySelector('h3').textContent,'みんなのQ&A');
  assert.deepEqual(entries().map(item => item.querySelector('.qa-origin .sr-only').textContent),
    ['事前に自動生成','事前に自動生成','利用者の質問から生成','利用者の質問から生成']);
  assert.deepEqual(entries().map(item => item.querySelector('.qa-origin [aria-hidden]').textContent),
    ['事前','事前','ユーザー','ユーザー']);
  assert.deepEqual(entries().map(item => item.querySelector('.qa-field-label').textContent + item.querySelector('.qa-field-label').nextElementSibling.textContent),
    ['質問教材の質問','質問後の教材の質問','質問Webの質問','質問共有された質問']);
  assert.match(entries()[0].querySelector('.qa-meta').textContent,/仕組み/);
  assert.match(entries()[2].querySelector('.qa-meta').textContent,/Gemini 3.7 Flash/);
  for (const entry of entries()) {
    const button = entry.querySelector('h4 button'), answer = entry.querySelector('.qa-answer');
    const line = button.querySelector('.qa-question-line');
    assert.equal(line.lastElementChild, line.querySelector('.qa-origin'));
    assert.equal(line.lastElementChild.previousElementSibling, line.querySelector('.qa-field-label + span'));
    assert.equal(button.getAttribute('aria-controls'),answer.id);
    assert.equal(answer.hidden,true);
    button.click();
    assert.equal(button.getAttribute('aria-expanded'),'true');
    assert.equal(answer.hidden,false);
    assert.equal(answer.querySelector('strong').textContent,'回答');
  }
  assert.equal(entries()[3].querySelector('.qa-answer div').textContent,shared.answer);
  assert.deepEqual(calls.filter(x => x.options?.method === 'POST').map(x => x.path.pathname),['/ai/question_qa/view']);
  assert.ok(calls.filter(x => !x.options?.method).every(x => !x.options.headers && x.options.cache === 'no-store'));
  assert.ok(!calls.some(x => x.path.searchParams.get('collection') === 'all' || x.path.searchParams.get('collection') === 'community'));
});

test('new posts and legacy questions interleave with prepared sets by date; missing dates come last', async t => {
  const {api, e, entries} = setup(t, {local:[{...archived,id:'undated',question:'日付なし'}]});
  e.preparedDate = '2026-09-20T00:00:00Z';
  e.prepared = [{...prepared,order:2,question:'教材2'}, {...prepared,order:1,question:'教材1'}];
  e.archived = [{...archived,created_at:'2026-09-20 00:00:01'}];
  e.shared = [{...shared,published_at:'2026-09-20T08:59:59+09:00'}, {...shared,id:'desktop-new',question:'新しい質問',published_at:'2026-09-21T10:00:00Z'}];
  await api.loadQaItems();
  assert.deepEqual(entries().map(el => el.querySelector('.qa-field-label').nextElementSibling.textContent),
    ['新しい質問',archived.question,'教材1','教材2',shared.question,'日付なし']);
});

test('the adjacent read actions can open a specific saved deep dive directly', t => {
  const {api,w} = setup(t,{url:'https://asv.example/?q='+serial+'#deep-dive'});
  assert.equal(api.communityQaBtn.nextElementSibling,w.deepDiveEntry);
  let opened=0;
  w.deepDiveEntry.addEventListener('click',()=>opened++);
  api.initCommunityQa();
  api.openLinkedStudyMaterial(w.document.body,serial);
  api.openLinkedStudyMaterial(w.document.body,serial);
  assert.equal(opened,1);
  assert.equal(w.document.activeElement,w.deepDiveEntry);
});

test('a wrongly scoped response or a withdrawn post never reappears from a cached question or delayed load', async t => {
  let hold = false, release;
  const {api, e, entries} = setup(t, {local:[{...shared,desktopShared:true}], handler(path) {
    if (hold && path.pathname === '/desktop-ai/qa') return new Promise(resolve => {release = resolve;});
  }});
  e.collection = 'community';
  await api.loadQaItems();
  assert.equal(entries().length,2);
  e.collection = 'web-community';
  await api.loadQaItems();
  assert.equal(entries().length,3);
  hold = true;
  const slow = api.loadQaItems();
  assert.equal(entries().length,0);
  hold = false;
  e.shared = [];
  await api.loadQaItems();
  release(ok({collection:'web-community', items:[shared]}));
  await slow;
  assert.equal(entries().length,2);
  assert.ok(!api.qaSection.textContent.includes(shared.question));
});

test('a failing source still allows another source or an archived question to be read', async t => {
  const {api, entries} = setup(t,{local:[archived], handler(path) {
    if (path.pathname === '/desktop-ai/qa' || path.pathname === '/ai/question_qa') return {ok:false};
  }});
  await api.loadQaItems();
  assert.equal(entries().length,2);
  assert.match(api.qaSection.querySelector('[role=status]').textContent,/一部の取得に失敗/);
});

test('publication changes refresh the open question and replace withdrawn index entries', async t => {
  const {w,api,entries,calls,e,changed} = setup(t);
  api.initCommunityQa();
  api.qaSection.hidden = false;
  await Promise.all([api.loadQaItems(),api.loadQaSerials()]);
  assert.ok(e.state.qaSerials.has(serial));
  e.shared = [];
  e.index = {serials:['A01-002'],latest_by_serial:{'A01-002':'2026-12-02'}};
  changed(serial);
  await new Promise(r => setImmediate(r));
  assert.equal(entries().length,2);
  assert.deepEqual([...e.state.qaSerials], ['A01-002']);
  assert.ok(!(serial in e.state.qaLatestBySerial));
  const count = calls.length;
  api.qaSection.hidden = true;
  changed(serial);
  await new Promise(r => setImmediate(r));
  assert.equal(calls.length, count+1);
  assert.equal(w.document.activeElement,w.document.body);
});

test('single-question community links open and focus their matching panel exactly once', async t => {
  for (const [path, wanted] of [
    ['?q=A01-001#community-qa',true], ['?q=A01-002#community-qa',false],
    ['?q=A01-001%2CA01-002#community-qa',false],['?q=A01-001&q=A01-002#community-qa',false],['?q=A01-001',false]
  ]) {
    const {w,api} = setup(t,{url:'https://asv.example/' + path});
    api.initCommunityQa();
    api.openLinkedStudyMaterial(w.document.body,serial);
    assert.equal(!api.qaSection.hidden,wanted,path);
    if (wanted) {
      assert.equal(w.document.activeElement,api.communityQaBtn);
      await new Promise(resolve => setImmediate(resolve));
      api.communityQaBtn.click();
      api.openLinkedStudyMaterial(w.document.body,serial);
      assert.equal(api.qaSection.hidden,true);
    }
  }
});
