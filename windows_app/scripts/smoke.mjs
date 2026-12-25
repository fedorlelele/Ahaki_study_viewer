import assert from 'node:assert/strict';
import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join, resolve} from 'node:path';
import {_electron} from 'playwright-core';
import electron from 'electron';
import {checkNativeMenu} from './menu-smoke.mjs';

const executable = process.argv[2];
const profile = await mkdtemp(join(tmpdir(),'asv-window-qa-'));
async function launch() {
  const session = await _electron.launch({
    env: {...process.env, ASV_TEST_OFFLINE: '1'},
    executablePath:executable ? resolve(executable) : electron,
    args:[...(executable ? [] : ['.']), '--user-data-dir=' + profile],
    timeout:60000
  });
  try {
    const page = await session.firstWindow();
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    await page.locator('#problem:not([hidden]) #stem').waitFor({timeout:60000});
    assert.equal(await session.evaluate(({app}) => app.isPackaged), Boolean(executable));
    return {session,page,errors};
  } catch (e) {
    for (const page of session.windows()) console.error('Startup', page.url(), await page.locator('body').innerText().catch(()=>''));
    await session.close(); throw e;
  }
}
async function clickRowEnd(page, control, rowSelector) {
  await control.scrollIntoViewIfNeeded();
  const point = await control.evaluate((el, selector) => {
    const row = selector ? el.closest(selector) : el;
    const right = row.getBoundingClientRect().right - parseFloat(getComputedStyle(row).paddingRight);
    const bounds = el.getBoundingClientRect();
    return {x: right - 4, y: bounds.top + bounds.height / 2};
  }, rowSelector);
  await page.mouse.click(point.x, point.y);
}

async function checkDisclosure(page, id, rowSelector) {
  const details = page.locator(id);
  const summary = details.locator('summary');
  for (const open of [true, false, true]) {
    await clickRowEnd(page, summary, rowSelector);
    assert.equal(await details.evaluate(el => el.open), open, id + ' toggles at the end of its row');
  }
  await summary.press('Space');
  assert.ok(!await details.evaluate(el => el.open));
}

async function checkChatDisclosures(session, page) {
  // Use a fixture account so both authenticated disclosures can be tested offline.
  const state = await page.evaluate(() => window.asv.chat.invoke('state'));
  await session.evaluate(({BrowserWindow}, previous) => {
    const contents = BrowserWindow.getAllWindows()[0].webContents;
    const fixture = {...previous, accounts:[{id:'fixture', label:'テスト用'}],
      activeAccountId:'fixture', canAsk:true, signedIn:true};
    contents.ipc.handle('chat:request', (_e, name) => name === 'history' ? [] : fixture);
    contents.send('chat:changed', {type:'state', state:fixture});
  }, state);
  try {
    await page.locator('#chat-settings-open').press('Enter');
    await checkDisclosure(page, '#chat-account', '.chat-session');
    await checkDisclosure(page, '#chat-models', '.chat-session');
    await page.keyboard.press('Escape');
    assert.equal(await page.evaluate(() => document.activeElement.id), 'chat-settings-open');
  } finally {
    await session.evaluate(({BrowserWindow}, previous) => {
      const contents = BrowserWindow.getAllWindows()[0].webContents;
      contents.ipc.removeHandler('chat:request');
      contents.send('chat:changed', {type:'state', state:previous});
    }, state);
  }
}

async function checkReadingSpace(session, page) {
  const original = await page.evaluate(() => window.asv.chat.invoke('state'));
  const size = await session.evaluate(({BrowserWindow}) => BrowserWindow.getAllWindows()[0].getContentSize());
  const appearance = await page.evaluate(() => ['size','spacing'].map(key => document.getElementById(key).value));
  async function setAppearance(values) {
    await page.evaluate(([size,spacing]) => {
      for (const [key,value] of Object.entries({size,spacing})) {
        const field = document.getElementById(key);
        field.value = value;
        field.dispatchEvent(new Event('change'));
      }
    }, values);
  }
  const turn = {id:'read-test',question:'この選択肢を説明してください。',state:'complete',
    answer:Array.from({length:45},(_,index)=>'段落'+(index+1)+'。長い回答を行ごとに読みます。').join('\n\n')};
  try {
    await setAppearance([40,18]);
    for (const [provider,width,height] of [['personal',1180,780],['school',700,540]]) {
      await session.evaluate(({BrowserWindow}, {original,provider,width,height,turn}) => {
        const win = BrowserWindow.getAllWindows()[0], contents=win.webContents;
        win.setContentSize(width,height);
        const state={...original,provider,threadScope:provider,activeAccountId:provider,
          signedIn:true,canAsk:true,school:{...original.school,connected:true,eligible:true,schoolAutoConsent:true,schoolWeb:true}};
        contents.ipc.removeHandler('chat:request');
        contents.ipc.handle('chat:request',(_e,name) => name==='history' ? [turn] : state);
        contents.send('chat:changed',{type:'state',state});
      }, {original,provider,width,height,turn});
      await page.waitForFunction(({width,provider})=>(window.innerWidth<=780)===(width<=780) &&
        document.querySelector('#chat-title').textContent === (provider==='school'?'学校AI':'ChatGPT') &&
        Boolean(document.querySelector('.chat-read-answer:not([hidden])')), {width,provider});
      const ratio = await page.evaluate(()=>{
        const region=document.querySelector('#chat-transcript');
        const box=document.querySelector('#chat-panel').getBoundingClientRect();
        const send=document.querySelector('#chat-send').getBoundingClientRect();
        if (send.bottom>box.bottom+1 || region.scrollHeight<=region.clientHeight) return 0;
        return region.clientHeight/box.height;
      });
      assert.ok(ratio>0.50,provider+' at 40pt: transcript should occupy most of the panel, actual '+ratio);
      await page.locator('.chat-read-answer').press('Enter');
      const field=page.getByRole('textbox',{name:'AIの回答',exact:true});
      await field.waitFor();
      assert.equal(await field.evaluate(el=>el===document.activeElement && el.selectionStart===0), true);
      await field.press('ArrowRight');
      assert.equal(await field.evaluate(el=>el.selectionStart),1);
      await field.press('ArrowDown');
      assert.ok(await field.evaluate(el=>el.selectionStart>1));
      await field.press('Control+End');
      // macOS maps End to scrolling; Command+ArrowDown moves the caret to the last line.
      if (process.platform==='darwin') await field.press('Meta+ArrowDown');
      assert.ok(await field.evaluate(el=>el.selectionStart===el.value.length && el.scrollTop>0));
      assert.match(await field.inputValue(), /段落45/);
      const reading = await field.evaluate(el=>({height:el.clientHeight,viewport:window.innerHeight,width:window.innerWidth}));
      assert.ok(reading.height>reading.viewport*.60);
      await field.press('Escape');
      assert.equal(await page.evaluate(()=>document.activeElement.className),'chat-read-answer');
      console.log(`Chat ${provider} ${reading.width}×${reading.viewport} at 40pt/18pt: transcript ${Math.round(ratio*100)}%, reading area ${reading.height}/${reading.viewport}px`);
    }
  } finally {
    await setAppearance(appearance);
    await session.evaluate(({BrowserWindow},{original,size})=>{
      const win=BrowserWindow.getAllWindows()[0]; win.setContentSize(...size);
      win.webContents.ipc.removeHandler('chat:request');
      win.webContents.send('chat:changed',{type:'state',state:original});
    },{original,size});
  }
}

async function checkDesktopSharing(session, page) {
  const previous = await page.evaluate(() => window.asv.chat.invoke('state'));
  await session.evaluate(({BrowserWindow}, original) => {
    const contents = BrowserWindow.getAllWindows()[0].webContents;
    const school = {...original.school,connected:false,eligible:false,mode:null,schoolAutoConsent:false,personalMode:null,personalSettingsAvailable:false,personalWebAvailable:true,schoolWeb:null,personalWeb:null};
    const state = {...original,provider:'personal',school};
    const item = {id:'example',question:'共有する質問ですか？',answer:'公開する回答です。',published_at:'2026-12-02T00:30:00Z'};
    const turn = {id:'personal-turn',state:'complete',question:'元の質問',answer:'元の回答'};
    globalThis.asvSmokePublication = [];
    contents.ipc.handle('study:deep-dive',(_e,serial) => {
      if (serial !== 'A01-001') throw new Error('Unexpected deep-dive problem');
      return {text:'## 学習の要点\n\n詳しい説明を読みます。', cached:false};
    });
    const updateTurn = () => contents.send('chat:changed',{type:'turn',accountId:state.activeAccountId,problemId:'A01-001',turn});
    contents.ipc.handle('chat:request',(_e,name,payload) => {
      if (name === 'schoolSendCode') school.otpEmail = payload.email.trim().toLowerCase();
      if (name === 'schoolVerifyCode') {
        if (payload.code.normalize('NFKC') !== '012345' || payload.email !== school.otpEmail || payload.remember !== false) throw new Error('OTP fixture mismatch');
        Object.assign(school,{connected:true,eligible:true,verified:true,personalSettingsAvailable:true,personalUsesSchool:true,userId:'demo',email:school.otpEmail,otpEmail:''});
        Object.assign(state,{provider:'school',signedIn:true,canAsk:true,activeAccountId:'school:demo',threadScope:'school:demo',modelId:'school-model',effort:'low'});
      }
      if (name === 'schoolSettings') {
        if (payload.source === 'school') school.schoolAutoConsent = payload.schoolAutoConsent;
        school[payload.source === 'personal' ? 'personalMode' : 'mode'] = payload.mode;
        school[payload.source === 'personal' ? 'personalWeb' : 'schoolWeb'] = payload.webShare;
      }
      if (name === 'provider') {
        state.provider = payload.id; state.activeAccountId = 'personal:demo'; state.threadScope = 'personal:demo';
      }
      if (name === 'history') return turn.sharing && state.provider === 'personal' ? [turn] : [];
      if (name === 'send' && state.provider === 'personal' && school.personalMode === 'review') {
        globalThis.asvSmokePublication.push('candidate');
        turn.sharing = {status:'pending',item:{...item,web_share:school.personalWeb,web_share_revision:school.personalWeb ? 'example-revision' : null}}; updateTurn();
      }
      if (name === 'decideCandidate') {
        globalThis.asvSmokePublication.push(payload.decision);
        turn.sharing = {status:'published',item}; updateTurn();
      }
      if (name === 'publicQA') return payload.collection === 'community'
        ? [{id:'legacy',question:'時刻なし',answer:'旧資料'},item,
           {id:'old-web',question:'旧Webの質問',answer:'旧Webの回答',created_at:'2026-11-01T00:00:00Z'}]
        : [{id:'existing-1',question:'教材の質問ですか？',answer:'教材の回答です。',published_at:'2026-10-02T00:00:00Z'},
           {id:'existing-2',question:'同時刻の教材2',answer:'教材2の回答',published_at:'2026-10-02T00:00:00Z'}];
      return state;
    });
    contents.send('chat:changed',{type:'state',state});
  },previous);
  try {
    await page.locator('#chat-settings-open').click();
    await page.locator('#chat-school-settings').click();
    assert.equal(await page.locator('#school-remember').isChecked(),false);
    await page.locator('#school-email').fill('demo@st.spec.ed.jp');
    await page.locator('#school-code-send').press('Enter');
    const code = page.getByRole('textbox',{name:'メールの確認コード（数字6桁）'});
    await code.waitFor();
    assert.equal(await code.evaluate(el => el === document.activeElement),true);
    await page.getByRole('button',{name:'確認コードを再送する'}).press('Enter');
    await code.fill('０１２３４５');
    await code.press('Enter');
    await page.locator('#sharing-dialog[open]').waitFor();
    assert.equal(await page.locator('#school-code').inputValue(),'');
    assert.equal(await page.locator('#school-auto-consent').isChecked(),false);
    await page.locator('#school-auto-consent').check();
    assert.match(await page.locator('#sharing-explanation').innerText(),/全利用者/);
    assert.ok(await page.locator('#sharing-web').isHidden());
    assert.match(await page.locator('#sharing-save').innerText(),/公開に同意/);
    await page.locator('#sharing-save').press('Enter');
    await page.locator('#sharing-dialog').waitFor({state:'hidden'});
    assert.match(await page.locator('#chat-school-model').textContent(),/school-model.*低/);
    assert.ok(await page.locator('#chat-models').isHidden());
    await page.getByRole('combobox',{name:'質問に使うAI'}).selectOption('personal');
    await page.locator('#sharing-dialog[open]').waitFor();
    assert.match(await page.locator('#sharing-title').innerText(),/個人のChatGPT/);
    assert.match(await page.locator('#sharing-disclosure').innerText(),/学校のAIに送/);
    await page.locator('#sharing-mode').selectOption('review');
    assert.equal(await page.locator('#sharing-web').isChecked(),false);
    await page.locator('#sharing-web').press('Space');
    assert.equal(await page.locator('#sharing-web').isChecked(),true);
    await page.locator('#sharing-save').press('Enter');
    await page.locator('#sharing-dialog').waitFor({state:'hidden'});
    assert.equal(await page.locator('#chat-provider').inputValue(),'personal');
    await page.locator('#settings-close').press('Enter');
    assert.ok(await page.locator('#chat-models').isHidden());
    await page.locator('#chat-prompt').fill('元の質問');
    await page.locator('#chat-prompt').press('Enter');
    await page.getByText(/この内容で登録すると、ログインしていない人を含むWeb版・Mac版・Windows版/).waitFor();
    const field = page.getByRole('textbox',{name:'公開候補の質問',exact:true});
    assert.equal(await field.inputValue(),'共有する質問ですか？');
    await field.focus();
    await field.press('Home');
    await field.press('ArrowRight');
    assert.equal(await field.evaluate(el => el.selectionStart),1);
    assert.deepEqual(await session.evaluate(() => globalThis.asvSmokePublication),['candidate']);
    await page.getByRole('button',{name:'この内容で登録する'}).press('Enter');
    await page.getByText('みんなのQ&Aに登録しました。',{exact:true}).waitFor();
    assert.deepEqual(await session.evaluate(() => globalThis.asvSmokePublication),['candidate','approve']);
    const panel = page.locator('.public-qa');
    await page.locator('#community-open').press('Enter');
    await panel.getByRole('textbox',{name:'質問 5',exact:true}).waitFor();
    assert.deepEqual(await panel.locator('.qa-question-line textarea').evaluateAll(fields=>fields.map(field=>field.value)),
      ['共有する質問ですか？','旧Webの質問','教材の質問ですか？','同時刻の教材2','時刻なし']);
    for (const [index,badge,origin,expected] of [[1,'ユーザー','利用者の質問から生成','公開する回答です。'],[3,'事前','事前に自動生成','教材の回答です。']]) {
      const article = panel.getByRole('article').filter({has:page.getByRole('heading',{name:'質問 '+index,exact:true})});
      const question = article.getByRole('textbox',{name:'質問 '+index,exact:true});
      await article.waitFor();
      assert.deepEqual(await article.locator('.qa-field > :is(strong,h3)').allTextContents(),['質問','回答']);
      assert.equal(await question.getAttribute('aria-description'),origin);
      assert.equal(await article.locator('.qa-origin').innerText(),badge);
      assert.ok(await article.locator('.qa-origin').evaluate(el => {
        const text = document.createRange();
        text.selectNodeContents(el.previousSibling);
        const last = Array.from(text.getClientRects()).at(-1), pill = el.getBoundingClientRect();
        return getComputedStyle(el).visibility === 'visible' && getComputedStyle(el).borderTopStyle === 'solid'
          && parseFloat(getComputedStyle(el).fontSize) < parseFloat(getComputedStyle(el.parentElement).fontSize)
          && Math.abs(pill.left-last.right) < 12 && pill.top < last.bottom && pill.bottom > last.top;
      }));
      await question.press('Home');
      await question.press('ArrowRight');
      assert.equal(await question.evaluate(el => el.selectionStart),1);
      const answer = panel.getByRole('textbox',{name:'回答 '+index,exact:true});
      assert.equal(await answer.inputValue(),expected);
      await answer.press('Home');
      await answer.press('ArrowRight');
      assert.equal(await answer.evaluate(el => el.selectionStart),1);
    }
    const qaButton = page.locator('#community-open'), deepButton = page.locator('#deep-open');
    await qaButton.focus(); await qaButton.press('Tab');
    assert.ok(await deepButton.evaluate(el => el === document.activeElement));
    // Tab can still be scrolling the reader. Sample both buttons in the same frame.
    const [qaRect,deepRect] = await page.evaluate(() => ['community-open','deep-open'].map(id=>{
      const {x,y} = document.getElementById(id).getBoundingClientRect();
      return {x,y};
    }));
    assert.ok(Math.abs(qaRect.y - deepRect.y) < 2 && qaRect.x < deepRect.x, JSON.stringify({qaRect,deepRect}));
    await deepButton.press('Enter');
    assert.ok(await panel.isHidden());
    await page.locator('#deep-body').getByRole('heading',{name:'学習の要点'}).waitFor();
    await page.locator('#deep-reading-mode').press('Enter');
    const caret = page.locator('#deep-body textarea');
    assert.match(await caret.inputValue(),/詳しい説明/);
    await caret.press('Home'); await caret.press('ArrowRight');
    assert.equal(await caret.evaluate(el => el.selectionStart),1);
    await deepButton.press('Enter');
  } finally {
    await session.evaluate(({BrowserWindow}, original) => {
      const contents = BrowserWindow.getAllWindows()[0].webContents;
      contents.ipc.removeHandler('chat:request');
      contents.send('chat:changed',{type:'state',state:original});
      contents.ipc.removeHandler('study:deep-dive');
      delete globalThis.asvSmokePublication;
    },previous);
  }
}

async function checkSharedQuestions(page) {
  const ids = [
    'A01-047','A17-040','A18-043','A23-037','A25-032','A34-023','A08-045','A11-047',
    'A18-040','A20-040','A26-030','A28-031','A02-045','A09-047','A14-042','A15-040',
    'A22-040','A07-046','A16-039','A19-037','A27-034','A12-045','A13-046','A21-041'
  ];
  await page.locator('#filters summary').click();
  await page.getByRole('combobox', {name:'科目', exact:true}).selectOption('医療概論');
  await page.getByRole('combobox', {name:'小項目', exact:true}).selectOption('現代の医療と社会');
  assert.equal(await page.locator('#filter-count').innerText(), '（2）');
  await page.locator('#filters summary').click();
  await page.keyboard.press('Control+f');
  const url = 'https://fedorlelele.github.io/Ahaki_study_viewer/web_app/?q=' +
    encodeURIComponent(ids.join(',')) + '&rseed=2868542852';
  await page.locator('#search').fill(url);
  await page.waitForFunction(() => document.querySelector('#result-count').textContent === '24 件の問題');
  assert.deepEqual(await page.locator('#results strong').allTextContents(), ids);
  assert.equal(await page.locator('#filter-count').innerText(), '');
  assert.equal(await page.locator('#serial').innerText(), ids[0]);
  await page.keyboard.press('Control+j');
  for (const serial of ids.slice(1)) {
    await page.keyboard.press('Control+]');
    assert.equal(await page.locator('#serial').innerText(), serial);
  }
  assert.ok(await page.locator('#next').isDisabled());
  await page.locator('#prev').click();
  assert.equal(await page.locator('#serial').innerText(), ids.at(-2));
}

async function checkSubjectBrowse(page) {
  const expected = await page.evaluate(async () => (await window.asv.home()).questions.filter(q =>
    q.subject === '生理学' && q.subtopics?.includes('体温') && q.exam_type === 'あん摩マッサージ指圧師'));
  const previousQuery = await page.locator('#search').inputValue();
  const previousSerial = await page.locator('#serial').innerText();
  const open = async () => {
    await page.keyboard.press('Control+f');
    await page.keyboard.press('Shift+Tab');
    assert.equal(await page.evaluate(() => document.activeElement.id), 'browse-open');
    await page.keyboard.press('Enter');
    await page.locator('#subject-browser[open]').waitFor();
  };
  const pick = async value => {
    const values = await page.locator('#browse-choices button').evaluateAll(buttons => buttons.map(b => b.value));
    assert.ok(values.includes(value), 'the catalog offers ' + value);
    await page.keyboard.press('Home');
    for (let i = 0; i < values.indexOf(value); i++) await page.keyboard.press('ArrowDown');
    assert.equal(await page.evaluate(() => document.activeElement.value), value);
    await page.keyboard.press('Enter');
  };
  await open();
  await pick('生理学');
  await page.keyboard.press('Escape');
  assert.equal(await page.locator('#search').inputValue(), previousQuery);
  assert.equal(await page.locator('#serial').innerText(), previousSerial);
  await open();
  await pick('生理学');
  await pick('体温');
  await page.keyboard.press('Shift+Tab');
  assert.equal(await page.evaluate(() => document.activeElement.id), 'browse-back');
  await page.keyboard.press('Enter');
  assert.equal(await page.evaluate(() => document.activeElement.value), '体温');
  await page.keyboard.press('Enter');
  await pick('あん摩マッサージ指圧師');
  assert.equal(await page.locator('#serial').innerText(), expected[0].serial);
  assert.equal(await page.locator('#position').innerText(), '1 / ' + expected.length);
  assert.equal(await page.evaluate(() => document.activeElement.id), expected[0].case_text ? 'case' : 'stem');
  await page.keyboard.press('Control+]');
  assert.equal(await page.locator('#serial').innerText(), expected[1].serial);
  await page.locator('#filters summary').click();
  await page.locator('#reset-filters').click();
  await page.locator('#filters summary').click();
}

async function checkReadingNavigation(session, page) {
  const clinical = await page.evaluate(async () => {
    const {questions} = await window.asv.home();
    const question = questions.find(q => q.case_text?.includes('\n') && q.explanation_latest);
    if (!question) throw new Error('A multiline clinical case with an explanation is required');
    return question;
  });
  // Observe the app's own speech requests independently of the OS screen reader.
  await session.evaluate(({BrowserWindow}) => {
    globalThis.asvSmokeSpeech = [];
    BrowserWindow.getAllWindows()[0].webContents.ipc.handle('speech:speak', (_event, request) => {
      globalThis.asvSmokeSpeech.push(request.text);
    });
  });

  await page.keyboard.press('Control+f');
  await page.locator('#search').fill(clinical.serial);
  await page.waitForFunction(serial => document.querySelector('#serial').textContent === serial, clinical.serial);
  await page.keyboard.press('Control+j');
  await page.keyboard.press('Enter');
  const caseField = page.getByRole('textbox', {name:'症例文',exact:true});
  const stem = page.getByRole('textbox', {name:'問題文',exact:true});
  const explanation = page.getByRole('textbox', {name:'解説',exact:true});
  const focusedReadOnly = el => el === document.activeElement &&
    (el.readOnly || el.getAttribute('aria-readonly') === 'true');
  assert.ok(await caseField.evaluate(focusedReadOnly));
  assert.equal(await caseField.inputValue(), clinical.case_text);
  const cdp = await page.context().newCDPSession(page);
  const {nodes} = await cdp.send('Accessibility.getFullAXTree');
  await cdp.detach();
  const accessibleCase = nodes.find(n => n.role?.value === 'textbox' && n.name?.value === '症例文');
  assert.equal(accessibleCase?.value?.value, clinical.case_text);
  assert.ok(accessibleCase.properties.some(p => p.name === 'readonly' && p.value.value));
  assert.ok(accessibleCase.properties.some(p => p.name === 'multiline' && p.value.value));
  const choiceButtons = nodes.filter(n => n.role?.value === 'button' && /^選択肢\d+\s/.test(n.name?.value));
  assert.equal(choiceButtons.length, clinical.choices.length);
  for (const choice of choiceButtons) {
    assert.equal(choice.description?.value || '', '', 'choice descriptions should not announce a shortcut');
    assert.ok(!choice.properties?.some(p => p.name === 'keyshortcuts' && p.value.value));
  }
  assert.ok(await caseField.evaluate(el => el.scrollHeight <= el.clientHeight + 1),
    'the whole multiline case remains visible without an inner scrollbar');
  assert.equal(await caseField.evaluate(el => el.selectionStart), 0);
  await page.keyboard.press('ArrowRight');
  assert.equal(await caseField.evaluate(el => el.selectionStart), 1);
  await page.keyboard.press('ArrowDown');
  assert.ok(await caseField.evaluate(el => el.selectionStart > 1));
  await page.keyboard.press('Shift+ArrowRight');
  assert.ok(await caseField.evaluate(el => el.selectionEnd > el.selectionStart));
  await page.keyboard.type('x');
  assert.equal(await caseField.inputValue(), clinical.case_text);
  await page.keyboard.press('Tab');
  assert.ok(await stem.evaluate(focusedReadOnly));
  assert.equal(await stem.inputValue(), clinical.stem);
  await page.keyboard.press('Shift+Tab');
  assert.ok(await caseField.evaluate(el => el === document.activeElement));
  await page.locator('a.skip').focus();
  await page.keyboard.press('Enter');
  assert.ok(await caseField.evaluate(el => el === document.activeElement));
  assert.ok(await explanation.isHidden());
  await page.keyboard.press('Tab');
  await page.keyboard.press('Tab');
  assert.equal(await page.evaluate(() => document.activeElement.dataset.choice), '1');
  const firstChoice = page.getByRole('button', {name:/^選択肢1\s+\S/});
  assert.equal(await firstChoice.getAttribute('aria-label'), '選択肢1　' + clinical.choices[0]);
  assert.ok(await firstChoice.evaluate(el => el === document.activeElement));
  await page.keyboard.press('Enter');
  const feedback = page.locator('#feedback');
  assert.ok(await feedback.evaluate(el => el === document.activeElement));
  const selected = page.getByRole('button', {name:/^選択肢1\s+[\s\S]+\s+あなたの回答$/});
  assert.equal(await selected.getAttribute('aria-disabled'), 'true');
  await page.keyboard.press('Shift+Tab');
  const gradedChoices = page.locator('#choices button');
  assert.ok(await gradedChoices.last().evaluate(el => el === document.activeElement));
  await page.keyboard.press('Enter');
  assert.equal(await selected.count(), 1);
  await page.keyboard.press('Tab');
  assert.ok(await feedback.evaluate(el => el === document.activeElement));
  await page.keyboard.press('Tab');
  assert.equal(await page.evaluate(() => document.activeElement.id), 'key-answer');
  await page.keyboard.press('Tab');
  if (await page.locator('#answer-note').isVisible()) {
    assert.equal(await page.evaluate(() => document.activeElement.id), 'answer-note');
    await page.keyboard.press('Tab');
  }
  assert.ok(await explanation.evaluate(focusedReadOnly));
  assert.equal(await explanation.inputValue(), clinical.explanation_latest);
  assert.deepEqual(await session.evaluate(() => globalThis.asvSmokeSpeech), []);
  await page.locator('#read').click();
  assert.ok(await session.evaluate(() => globalThis.asvSmokeSpeech.length === 1));
  await session.evaluate(({BrowserWindow}) => {
    BrowserWindow.getAllWindows()[0].webContents.ipc.removeHandler('speech:speak');
    delete globalThis.asvSmokeSpeech;
  });
}
let current;
try {
  current = await launch();
  const {page,errors} = current;
  assert.equal(await page.locator('#serial').innerText(),'A01-001');
  await checkNativeMenu(current.session, page);
  const report = page.locator('#asv-feedback-dialog');
  await page.locator('#feedback-open').click();
  await report.waitFor({timeout:5000});
  assert.equal(await report.locator('[name=category]').inputValue(),'request');
  assert.equal(await report.locator('[name=serial]').inputValue(),'');
  await page.keyboard.press('Escape');
  await report.waitFor({state:'detached'});
  await page.locator('#problem-feedback').click();
  assert.equal(await report.locator('[name=serial]').inputValue(),'A01-001');
  await report.locator('[name=message]').fill('オフライン送信テスト');
  await page.keyboard.press('Control+3');
  assert.ok(await page.locator('#solution').isHidden());
  await report.locator('.asv-submit').click();
  await report.getByRole('alert').filter({hasText:'オフライン'}).waitFor({timeout:5000});
  assert.equal(await report.locator('[name=message]').inputValue(),'オフライン送信テスト');
  await report.locator('.asv-cancel').click();
  await report.waitFor({state:'detached'});
  assert.equal(await page.evaluate(() => document.activeElement.id),'problem-feedback');
  const count=await page.locator('#result-count').innerText();
  assert.ok(parseInt(count.replaceAll(',',''),10)>10000,count);
  const originalSize = await current.session.evaluate(({BrowserWindow}) => {
    const window = BrowserWindow.getAllWindows()[0];
    const size = window.getContentSize();
    window.setContentSize(700, 540);
    return size;
  });
  await page.waitForFunction(() => window.innerWidth <= 780);
  await page.locator('#next').focus();
  assert.ok(await page.locator('#workspace').evaluate(el => el.scrollTop > 0));
  await page.keyboard.press('Enter');
  await page.waitForFunction(() => document.activeElement.id === 'stem');
  assert.notEqual(await page.locator('#serial').innerText(),'A01-001');
  assert.ok(await page.locator('#stem').evaluate(heading => {
    const bounds = heading.getBoundingClientRect();
    const viewport = document.querySelector('#workspace').getBoundingClientRect();
    return bounds.top >= viewport.top - 1 && bounds.bottom <= viewport.bottom + 1;
  }), 'the new question heading is visible in the narrow scrolling workspace');
  await page.keyboard.press('Tab');
  assert.equal(await page.evaluate(() => document.activeElement.dataset.choice),'1');
  await current.session.evaluate(({BrowserWindow}, size) => BrowserWindow.getAllWindows()[0].setContentSize(...size),originalSize);
  await checkDisclosure(page, '#filters', '#filters');
  await checkSharedQuestions(page);
  await checkSubjectBrowse(page);
  await checkReadingNavigation(current.session, page);
  await page.keyboard.press('Control+f');
  assert.equal(await page.evaluate(() => document.activeElement.id),'search');
  await page.locator('#search').fill('A01-001');
  await page.waitForFunction(() => document.querySelector('#serial').textContent === 'A01-001' &&
    document.querySelectorAll('#results [role=option]').length === 1);
  assert.ok(await page.locator('#case').isHidden());
  await page.keyboard.press('Control+j');
  await page.keyboard.press('Enter');
  assert.equal(await page.evaluate(() => document.activeElement.id), 'stem');
  await page.locator('#choices button[data-choice="3"]').click();
  await page.locator('#feedback').waitFor();
  assert.match(await page.locator('#feedback').innerText(),/正解/);
  await page.keyboard.press('Control+Shift+a');
  await page.locator('#chat-panel').waitFor();
  assert.equal(await page.evaluate(() => document.activeElement.id),'chat-prompt');
  assert.equal(await page.evaluate(async () => (await window.asv.chat.invoke('state')).signedIn),false);
  await checkChatDisclosures(current.session, page);
  await checkDesktopSharing(current.session, page);
  await checkReadingSpace(current.session, page);
  await page.locator('#chat-close').click();
  await page.locator('#settings-open').click();
  const shortcut = page.locator('#shortcut-list [data-action=search]');
  for (const side of ['label', 'end']) {
    if (side === 'label') await shortcut.getByText('検索欄へ移動').click();
    else await clickRowEnd(page, shortcut);
    assert.match(await shortcut.getAttribute('aria-label'), /キーを入力/);
    await page.keyboard.press('Escape');
    assert.doesNotMatch(await shortcut.getAttribute('aria-label'), /キーを入力/);
  }
  await page.locator('#strong-borders').check();
  assert.equal(await page.locator('#search').evaluate(el => getComputedStyle(el).borderTopWidth),'2px');
  await page.locator('#theme').selectOption('dark');
  await page.locator('#settings-close').click();
  if (process.platform === 'win32') {
    const voices = await page.evaluate(() => window.asv.speech.voices());
    assert.ok(Array.isArray(voices),'Windows speech engine returns a list');
    // The hosted runner may have no default audio device.
    console.log('Installed Windows voices:',voices.map(v=>v.language).join(', '));
    const encrypted = await current.session.evaluate(({safeStorage}) => {
      const sample=safeStorage.encryptString('ASV fixture');
      return safeStorage.decryptString(sample);
    });
    assert.equal(encrypted,'ASV fixture');
  }
  assert.deepEqual(errors,[]);
  await current.session.close(); current=null;
  current=await launch();
  await current.page.locator('#feedback').waitFor();
  assert.match(await current.page.locator('#feedback').innerText(),/正解/);
  await current.page.locator('#settings-open').click();
  assert.equal(await current.page.locator('#theme').inputValue(),'dark');
  assert.equal(await current.page.locator('#strong-borders').isChecked(),true);
  console.log('ASV search, grading, chat, settings and persisted answers passed.');
} finally {
  if (current) await current.session.close();
  await rm(profile,{recursive:true,force:true,maxRetries:5,retryDelay:400});
}
