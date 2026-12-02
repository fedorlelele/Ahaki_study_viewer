import {actions} from '../renderer/study-core.mjs';

export function installStudyMenu(Menu, sendCommand) {
  const commands = new Map();
  const separator = {type:'separator'};
  function command(id, key, title = actions[id][0]) {
    const item = {id, label:title.replaceAll('&','&&') + '(&' + key + ')', enabled:false,
      registerAccelerator:false, click:() => sendCommand(id)};
    commands.set(id,item);
    return item;
  }
  const template = [
    {label:'ファイル(&F)', submenu:[
      command('settings','S','設定…'), separator, {role:'quit',label:'終了(&X)'}
    ]},
    {label:'編集(&E)', submenu:[
      {role:'undo',label:'元に戻す(&U)'}, {role:'redo',label:'やり直す(&R)'}, separator,
      {role:'cut',label:'切り取り(&T)'}, {role:'copy',label:'コピー(&C)'},
      {role:'paste',label:'貼り付け(&P)'}, {role:'selectAll',label:'すべて選択(&A)'}
    ]},
    {label:'表示(&V)', submenu:[
      command('larger','I'), command('smaller','D'), separator, command('lookup','L','問題一覧の表示切り替え')
    ]},
    {label:'学習(&S)', submenu:[
      command('search','F'), command('results','L'), command('browse','B','教科から探す…'),
      command('problem','T','問題本文へ移動'), separator, command('prev','P'), command('next','N'), separator,
      ...[1,2,3,4].map(n => command('choice'+n,String(n))), command('retry','Y'), separator,
      command('read','R'), command('stop','O'), separator,
      command('community','Q','みんなのQ&A'), command('deep','D','深掘り解説'), command('ask','A','この問題について質問')
    ]},
    {label:'ヘルプ(&H)', submenu:[command('updates','U','アップデートを確認…')]}
  ];
  let menu;
  function build() {
    menu = Menu.buildFromTemplate(template);
    Menu.setApplicationMenu(menu);
  }
  build();
  return function update({enabled, shortcuts} = {}) {
    if (!Array.isArray(enabled) || !shortcuts || typeof shortcuts !== 'object') return;
    let reassign = false;
    for (const [id,item] of commands) {
      const active = enabled.includes(id);
      item.enabled = active;
      menu.getMenuItemById(id).enabled = active;
      const chord = shortcuts[id];
      // The renderer handles customized shortcuts (including IME and key assignment).
      // Display the chord here without registering a second key handler.
      const accelerator = Object.hasOwn(actions,id) && typeof chord === 'string' &&
        /^Ctrl\+(?:Alt\+)?(?:Shift\+)?[A-Z0-9+[\]\-]$/.test(chord) ? chord.replace(/\+\+$/, '+Plus') : undefined;
      if (item.accelerator !== accelerator) {
        item.accelerator = accelerator;
        reassign = true;
      }
    }
    if (reassign) build();
  };
}
