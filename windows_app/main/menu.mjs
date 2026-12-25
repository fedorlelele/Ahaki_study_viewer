import {createRequire} from 'node:module';
import {actions} from '../renderer/study-core.mjs';

const MF_GRAYED = 0x0001, MF_POPUP = 0x0010, MF_SEPARATOR = 0x0800;
const WM_COMMAND = 0x0111, WM_SYSCOMMAND = 0x0112, SC_KEYMENU = 0xF100;
const editCommands = new Map([
  ['undo',['元に戻す(&U)','Ctrl+Z']], ['redo',['やり直す(&R)','Ctrl+Y']],
  ['cut',['切り取り(&T)','Ctrl+X']], ['copy',['コピー(&C)','Ctrl+C']],
  ['paste',['貼り付け(&P)','Ctrl+V']], ['selectAll',['すべて選択(&A)','Ctrl+A']]
]);

function command(id, mnemonic, title = actions[id][0]) {
  return {id, label:title.replaceAll('&','&&') + '(&' + mnemonic + ')'};
}
const sections = [
  ['ファイル(&F)', [command('settings','S','設定…'),null,command('quit','X','終了')]],
  ['編集(&E)', [...editCommands].flatMap(([id,[label,chord]]) =>
    [...(id === 'cut' ? [null] : []),{id,label,chord}])],
  ['表示(&V)', [command('larger','I'),command('smaller','D'),null,command('lookup','L','問題一覧の表示切り替え')]],
  ['学習(&S)', [
    command('search','F'),command('results','L'),command('browse','B','教科から探す…'),command('problem','T','問題本文へ移動'),
    null,command('prev','P'),command('next','N'),null,...[1,2,3,4].map(n => command('choice'+n,String(n))),command('retry','Y'),
    null,command('read','R'),command('stop','O'),null,command('community','Q','みんなのQ&A'),command('deep','D','深掘り解説'),
    command('ask','A','この問題について質問')
  ]],
  ['ヘルプ(&H)', [command('updates','U','アップデートを確認…'),command('feedback','F','フィードバックを送る…')]]
];

function followMenuContrast(window, koffi, user32, hwnd, bar, redraw) {
  const contrastInfo = koffi.struct({size:'uint32_t', flags:'uint32_t', defaultScheme:'uintptr_t'});
  const menuInfo = koffi.struct({size:'uint32_t', mask:'uint32_t', style:'uint32_t', height:'uint32_t',
    background:'uintptr_t', contextHelpId:'uint32_t', data:'uintptr_t'});
  const parameters = user32.func('__stdcall','SystemParametersInfoW','int',
    ['uint32_t','uint32_t',koffi.inout(koffi.pointer(contrastInfo)),'uint32_t']);
  const setInfo = user32.func('__stdcall','SetMenuInfo','int',['uintptr_t',koffi.pointer(menuInfo)]);
  const colorBrush = user32.func('uintptr_t __stdcall GetSysColorBrush(int)');
  const setTheme = koffi.load('uxtheme.dll').func('int32_t __stdcall SetWindowTheme(uintptr_t, str16, str16)');
  const SPI_GETHIGHCONTRAST = 0x0042, HCF_HIGHCONTRASTON = 1, COLOR_MENU = 4;
  const MIM_BACKGROUND_AND_SUBMENUS = 0x80000002;
  let contrast = false;
  function apply() {
    if (window.isDestroyed()) return;
    const setting = {size:koffi.sizeof(contrastInfo)};
    if (!parameters(SPI_GETHIGHCONTRAST,setting.size,setting,0)) return;
    const active = (setting.flags & HCF_HIGHCONTRASTON) !== 0;
    if (active !== contrast) {
      // Keep USER's menu text, highlight and background on the same classic
      // system palette; a window's themed non-client painting can mix palettes.
      contrast = active;
      setTheme(hwnd,active ? '' : null,active ? '' : null);
      setInfo(bar,{size:koffi.sizeof(menuInfo),mask:MIM_BACKGROUND_AND_SUBMENUS,
        background:active ? colorBrush(COLOR_MENU) : 0});
    }
    redraw(hwnd);
  }
  let pending = false;
  function schedule() {
    if (pending) return;
    pending = true;
    setImmediate(() => { pending = false; apply(); });
  }
  // SetWindowTheme sends WM_THEMECHANGED itself. Re-read the flag after the
  // broadcast so live contrast/theme switches neither recurse nor recreate menus.
  for (const message of [0x0015,0x001A,0x031A]) window.hookWindowMessage(message,schedule);
  apply();
}

export function installStudyMenu(window, sendCommand) {
  const koffi = createRequire(import.meta.url)('koffi');
  const user32 = koffi.load('user32.dll');
  const createMenu = user32.func('uintptr_t __stdcall CreateMenu()');
  const createPopup = user32.func('uintptr_t __stdcall CreatePopupMenu()');
  const append = user32.func('int __stdcall AppendMenuW(uintptr_t, uint32_t, uintptr_t, str16)');
  const modify = user32.func('int __stdcall ModifyMenuW(uintptr_t, uint32_t, uint32_t, uintptr_t, str16)');
  const attach = user32.func('int __stdcall SetMenu(uintptr_t, uintptr_t)');
  const redraw = user32.func('int __stdcall DrawMenuBar(uintptr_t)');
  const destroy = user32.func('int __stdcall DestroyMenu(uintptr_t)');
  const defaultWindowProc = user32.func('intptr_t __stdcall DefWindowProcW(uintptr_t, uint32_t, uintptr_t, intptr_t)');
  const hwnd = window.getNativeWindowHandle().readBigUInt64LE();
  const menus = new Map();
  const bar = createMenu();
  if (!bar) throw new Error('Windowsのメニューバーを作成できません。');
  try {
    for (const [title, entries] of sections) {
      const popup = createPopup();
      if (!popup) throw new Error('Windowsのメニューを作成できません。');
      if (!append(bar,MF_POPUP,popup,title)) {
        destroy(popup);
        throw new Error('Windowsのメニューを追加できません。');
      }
      for (const entry of entries) {
        const number = 0x3000 + menus.size;
        const fixed = entry && (entry.id === 'quit' || editCommands.has(entry.id));
        const flags = entry ? (fixed ? 0 : MF_GRAYED) : MF_SEPARATOR;
        const label = entry?.chord ? entry.label+'\t'+entry.chord : entry?.label;
        if (!append(popup,flags,entry ? number : 0,label ?? null)) throw new Error('Windowsのメニュー項目を追加できません。');
        if (entry) menus.set(number,{...entry,popup,fixed,enabled:fixed,text:label});
      }
    }
    if (!attach(hwnd,bar)) throw new Error('Windowsのメニューバーを表示できません。');
  } catch (error) {
    destroy(bar);  // Also destroys each attached popup.
    throw error;
  }
  followMenuContrast(window,koffi,user32,hwnd,bar,redraw);
  // The attached HMENU and its submenus are owned by Windows until the window is destroyed.
  window.hookWindowMessage(WM_COMMAND, (wParam,lParam) => {
    if (lParam.readBigUInt64LE() !== 0n || wParam.readUInt16LE(2) !== 0) return;
    const item = menus.get(wParam.readUInt16LE());
    if (!item?.enabled) return;
    setImmediate(() => {
      if (window.isDestroyed()) return;
      if (item.id === 'quit') window.close();
      else if (editCommands.has(item.id)) window.webContents[item.id]();
      else sendCommand(item.id);
    });
  });

  // Chromium normally routes solitary Alt to its own menu. Enter the real
  // Windows menu loop; Windows owns arrow navigation, mnemonics and MSAA focus.
  let scheduled = false;
  function activateMenu(character = 0) {
    if (scheduled) return;
    scheduled = true;
    setImmediate(() => {
      try {
        if (!window.isDestroyed() && window.isFocused()) defaultWindowProc(hwnd,WM_SYSCOMMAND,SC_KEYMENU,character);
      } finally { scheduled = false; }
    });
  }
  let altAlone = false;
  window.on('blur', () => { altAlone = false; });
  window.webContents.on('before-input-event',(event,input) => {
    const plain = !input.control && !input.meta && !input.shift && !input.isComposing;
    if (input.key === 'Alt') {
      if (input.type === 'keyDown' && !input.isAutoRepeat) altAlone = plain;
      if (input.type === 'keyUp' && altAlone) {
        altAlone = false;
        event.preventDefault();
        activateMenu();
      }
    } else if (input.type === 'keyDown') {
      altAlone = false;
      if (plain && input.alt && /^[fevsh]$/i.test(input.key)) {
        event.preventDefault();
        activateMenu(input.key.toLowerCase().charCodeAt(0));
      }
    }
  });
  window.hookWindowMessage(WM_SYSCOMMAND,(wParam,lParam) => {
    if ((wParam.readUInt32LE() & 0xFFF0) === SC_KEYMENU && lParam.readBigUInt64LE() === 0n) activateMenu();
  });

  return function refresh({enabled, shortcuts} = {}) {
    if (!Array.isArray(enabled) || !shortcuts || typeof shortcuts !== 'object') return;
    for (const [number,item] of menus) {
      if (item.fixed) continue;
      const active = enabled.includes(item.id);
      const chord = Object.hasOwn(actions,item.id) ? shortcuts[item.id] : null;
      const text = typeof chord === 'string' && /^Ctrl\+(?:Alt\+)?(?:Shift\+)?[A-Z0-9+[\]\-]$/.test(chord)
        ? item.label+'\t'+chord : item.label;
      if (active === item.enabled && text === item.text) continue;
      if (!modify(item.popup,number,active ? 0 : MF_GRAYED,number,text)) throw new Error('メニュー項目を更新できません。');
      item.enabled = active;
      item.text = text;
    }
  };
}
