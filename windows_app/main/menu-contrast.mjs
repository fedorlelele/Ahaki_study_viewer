// Chromium erases the non-client area to black during WM_NCPAINT. In contrast
// mode paint the real HMENU's headings after that pass; Windows still owns all
// hit testing, menu navigation and accessible names.
export function followMenuContrast(window, koffi, user32, hwnd, bar, titles, redraw) {
  const gdi = koffi.load('gdi32.dll');
  const contrastInfo = koffi.struct({size:'uint32_t', flags:'uint32_t', defaultScheme:'uintptr_t'});
  const rect = koffi.struct({left:'int32_t', top:'int32_t', right:'int32_t', bottom:'int32_t'});
  const menuInfo = koffi.struct({size:'uint32_t', mask:'uint32_t', style:'uint32_t', height:'uint32_t',
    background:'uintptr_t', contextHelpId:'uint32_t', data:'uintptr_t'});
  const rectOut = koffi.out(koffi.pointer(rect));
  const rectIn = koffi.pointer(rect);
  const parameters = user32.func('__stdcall','SystemParametersInfoW','int',
    ['uint32_t','uint32_t',koffi.inout(koffi.pointer(contrastInfo)),'uint32_t']);
  const metricsForDpi = user32.func('int __stdcall SystemParametersInfoForDpi(uint32_t, uint32_t, void *, uint32_t, uint32_t)');
  const dpiForWindow = user32.func('uint32_t __stdcall GetDpiForWindow(uintptr_t)');
  const getWindowRect = user32.func('__stdcall','GetWindowRect','int',['uintptr_t',rectOut]);
  const getItemRect = user32.func('__stdcall','GetMenuItemRect','int',['uintptr_t','uintptr_t','uint32_t',rectOut]);
  const state = user32.func('uint32_t __stdcall GetMenuState(uintptr_t, uint32_t, uint32_t)');
  const getDC = user32.func('uintptr_t __stdcall GetWindowDC(uintptr_t)');
  const releaseDC = user32.func('int __stdcall ReleaseDC(uintptr_t, uintptr_t)');
  const color = user32.func('uint32_t __stdcall GetSysColor(int)');
  const brush = user32.func('uintptr_t __stdcall GetSysColorBrush(int)');
  const setInfo = user32.func('__stdcall','SetMenuInfo','int',['uintptr_t',koffi.pointer(menuInfo)]);
  const fill = user32.func('__stdcall','FillRect','int',['uintptr_t',rectIn,'uintptr_t']);
  const drawText = user32.func('__stdcall','DrawTextW','int',['uintptr_t','str16','int',rectIn,'uint32_t']);
  const createFont = gdi.func('uintptr_t __stdcall CreateFontIndirectW(void *)');
  const select = gdi.func('uintptr_t __stdcall SelectObject(uintptr_t, uintptr_t)');
  const deleteObject = gdi.func('int __stdcall DeleteObject(uintptr_t)');
  const textColor = gdi.func('uint32_t __stdcall SetTextColor(uintptr_t, uint32_t)');
  const backgroundMode = gdi.func('int __stdcall SetBkMode(uintptr_t, int)');
  const send = user32.func('intptr_t __stdcall SendMessageW(uintptr_t, uint32_t, uintptr_t, intptr_t)');
  const post = user32.func('int __stdcall PostMessageW(uintptr_t, uint32_t, uintptr_t, intptr_t)');
  const setTheme = koffi.load('uxtheme.dll').func('int32_t __stdcall SetWindowTheme(uintptr_t, str16, str16)');
  const registerMessage = user32.func('uint32_t __stdcall RegisterWindowMessageW(str16)');
  const paintMessage = registerMessage('ASV.DrawHighContrastMenu');
  const COLOR_MENU = 4, COLOR_MENUTEXT = 7, COLOR_HIGHLIGHT = 13, COLOR_HIGHLIGHTTEXT = 14;
  const MF_BYPOSITION = 0x0400, MF_HILITE = 0x0080;
  let contrast = false, font = 0, queued = false;

  function refreshPalette() {
    if (window.isDestroyed()) return;
    const setting = {size:koffi.sizeof(contrastInfo)};
    if (!parameters(0x0042,setting.size,setting,0)) return; // SPI_GETHIGHCONTRAST
    const active = (setting.flags & 1) !== 0; // HCF_HIGHCONTRASTON
    if (active !== contrast) {
      contrast = active;
      setTheme(hwnd,active ? '' : null,active ? '' : null);
      setInfo(bar,{size:koffi.sizeof(menuInfo),mask:0x80000002, // MIM_BACKGROUND | MIM_APPLYTOSUBMENUS
        background:active ? brush(COLOR_MENU) : 0});
    }
    if (font) { deleteObject(font); font = 0; }
    redraw(hwnd);
    schedulePaint();
  }
  function menuFont() {
    // NONCLIENTMETRICSW includes five LOGFONTW structures. lfMenuFont begins
    // at byte 224; these particular structures contain no pointer-size fields.
    const metrics = Buffer.alloc(504);
    metrics.writeUInt32LE(metrics.length);
    if (metricsForDpi(0x0029,metrics.length,metrics,0,dpiForWindow(hwnd))) { // SPI_GETNONCLIENTMETRICS
      font = createFont(metrics.subarray(224));
    }
    return font;
  }
  function paint() {
    queued = false;
    if (!contrast || window.isDestroyed()) return;
    const bounds = {};
    if (!getWindowRect(hwnd,bounds)) return;
    const dc = getDC(hwnd);
    if (!dc) return;
    const currentFont = font || menuFont();
    const originalFont = currentFont && select(dc,currentFont);
    const originalBkMode = backgroundMode(dc,1); // TRANSPARENT
    const originalColor = textColor(dc,color(COLOR_MENUTEXT));
    try {
      const hideAccessKeys = Number(send(hwnd,0x0129,0,0)) & 2; // WM_QUERYUISTATE / UISF_HIDEACCEL
      const format = 0x25 | (hideAccessKeys ? 0x100000 : 0); // CENTER, VCENTER, SINGLELINE, HIDEPREFIX
      for (const [index,title] of titles.entries()) {
        const item = {};
        if (!getItemRect(hwnd,bar,index,item)) continue;
        const box = {left:item.left - bounds.left, top:item.top - bounds.top,
          right:item.right - bounds.left, bottom:item.bottom - bounds.top};
        const highlighted = (state(bar,index,MF_BYPOSITION) & MF_HILITE) !== 0;
        fill(dc,box,brush(highlighted ? COLOR_HIGHLIGHT : COLOR_MENU));
        textColor(dc,color(highlighted ? COLOR_HIGHLIGHTTEXT : COLOR_MENUTEXT));
        drawText(dc,title,-1,box,format);
      }
    } finally {
      textColor(dc,originalColor);
      backgroundMode(dc,originalBkMode);
      if (originalFont) select(dc,originalFont);
      releaseDC(hwnd,dc);
    }
  }
  function schedulePaint() {
    if (contrast && !queued && !window.isDestroyed()) queued = Boolean(post(hwnd,paintMessage,0,0));
  }
  window.hookWindowMessage(paintMessage,paint);
  // Posted HWND messages also run inside the modal Windows menu loop. Queuing
  // after WM_MENUSELECT and non-client paints avoids drawing underneath Chromium.
  for (const message of [0x0085,0x0086,0x0047,0x011F,0x0128,0x0212,0x00A0]) {
    window.hookWindowMessage(message,schedulePaint);
  }
  let palettePending = false;
  function schedulePalette() {
    if (palettePending) return;
    palettePending = true;
    setImmediate(() => { palettePending = false; refreshPalette(); });
  }
  // SYSCOLORCHANGE, SETTINGCHANGE, THEMECHANGED, DPICHANGED.
  for (const message of [0x0015,0x001A,0x031A,0x02E0]) window.hookWindowMessage(message,schedulePalette);
  window.once('closed',() => { if (font) deleteObject(font); });
  refreshPalette();
}
