import assert from 'node:assert/strict';
import {execFile} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {promisify} from 'node:util';

const run = promisify(execFile);
const probeSource = fileURLToPath(new URL('../test/fixtures/native-menu-probe.cs', import.meta.url));
const contrastSource = fileURLToPath(new URL('../test/fixtures/native-menu-contrast.cs', import.meta.url));
// Send through Windows so the OS menu and the renderer both see ordinary keyboard input.
const sendKeys = String.raw`
$ErrorActionPreference = 'Stop'
Add-Type -Name Keyboard -Namespace AsvTest -MemberDefinition @'
[DllImport("user32.dll")] public static extern IntPtr GetForegroundWindow();
[DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr window);
[DllImport("user32.dll")] public static extern uint GetWindowThreadProcessId(IntPtr window, out uint processId);
[DllImport("user32.dll")] public static extern bool AttachThreadInput(uint first, uint second, bool attach);
[DllImport("kernel32.dll")] public static extern uint GetCurrentThreadId();
[DllImport("user32.dll")] public static extern IntPtr OpenInputDesktop(uint flags, bool inherit, uint access);
[DllImport("user32.dll")] public static extern bool CloseDesktop(IntPtr desktop);
[DllImport("user32.dll")] public static extern void keybd_event(byte key, byte scan, uint flags, UIntPtr extra);
'@
$target = [long]$env:ASV_TEST_WINDOW
if ([AsvTest.Keyboard]::GetForegroundWindow().ToInt64() -ne $target) {
  $shell = New-Object -ComObject WScript.Shell
  for ($i = 0; $i -lt 5; $i++) {
    [void]$shell.AppActivate([int]$env:ASV_TEST_APP_PID)
    [uint32]$ownerId = 0
    $ownerThread = [AsvTest.Keyboard]::GetWindowThreadProcessId([AsvTest.Keyboard]::GetForegroundWindow(), [ref]$ownerId)
    $callerThread = [AsvTest.Keyboard]::GetCurrentThreadId()
    $attached = $ownerThread -ne 0 -and [AsvTest.Keyboard]::AttachThreadInput($callerThread,$ownerThread,$true)
    try {
      [void][AsvTest.Keyboard]::SetForegroundWindow([IntPtr]$target)
    } finally {
      if ($attached) { [void][AsvTest.Keyboard]::AttachThreadInput($callerThread,$ownerThread,$false) }
    }
    Start-Sleep -Milliseconds 200
    if ([AsvTest.Keyboard]::GetForegroundWindow().ToInt64() -eq $target) { break }
  }
}
$foreground = [AsvTest.Keyboard]::GetForegroundWindow().ToInt64()
if ($foreground -ne $target) {
  $session = (Get-Process -Id $env:ASV_TEST_APP_PID).SessionId
  $desktop = [AsvTest.Keyboard]::OpenInputDesktop(0,$false,1)
  $hasDesktop = $desktop -ne [IntPtr]::Zero
  if ($hasDesktop) { [void][AsvTest.Keyboard]::CloseDesktop($desktop) }
  [uint32]$ownerId = 0
  [void][AsvTest.Keyboard]::GetWindowThreadProcessId([IntPtr]$foreground,[ref]$ownerId)
  $ownerName = (Get-Process -Id $ownerId -ErrorAction SilentlyContinue).ProcessName
  $info = "session=$session target=$target foreground=$foreground foregroundPid=$ownerId foregroundProcess=$ownerName inputDesktop=$hasDesktop interactive=$([Environment]::UserInteractive)"
  if (!$env:ASV_TEST_KEYS -and $env:ASV_TEST_ARCH -eq 'arm64') {
    Write-Output "ARM64 runner could not foreground ASV: $info"
    exit 0
  }
  throw "ASV must be the foreground window before sending keys: $info"
}
if (!$env:ASV_TEST_KEYS) { exit 0 }
foreach ($chord in $env:ASV_TEST_KEYS.Split(' ')) {
  $keys = [byte[]]$chord.Split(',')
  foreach ($key in $keys) {
    [AsvTest.Keyboard]::keybd_event($key, 0, 0, [UIntPtr]::Zero)
  }
  Start-Sleep -Milliseconds 35
  [array]::Reverse($keys)
  foreach ($key in $keys) {
    [AsvTest.Keyboard]::keybd_event($key, 0, 2, [UIntPtr]::Zero)
  }
  Start-Sleep -Milliseconds 160
}
`;

export async function checkNativeMenu(session, page) {
  if (process.platform !== 'win32') return;
  const handle = await session.evaluate(({BrowserWindow}) => {
    const win = BrowserWindow.getAllWindows()[0];
    win.show();
    win.focus();
    const handle = win.getNativeWindowHandle();
    return handle.length === 8 ? String(handle.readBigUInt64LE()) : String(handle.readUInt32LE());
  });
  const keys = {Alt:18, Down:40, Enter:13, Escape:27, Ctrl:17, Add:107, H:72, S:83, F:70, U:85, V:86, I:73, D:68};
  async function press(...strokes) {
    const chords = strokes.map(stroke => stroke.split('+').map(key => {
      assert.ok(Object.hasOwn(keys, key), 'Unknown test key ' + key);
      return keys[key];
    }).join(',')).join(' ');
    return run('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', sendKeys], {
      timeout: 30000, windowsHide: true,
      env: {...process.env, ASV_TEST_ARCH:process.arch, ASV_TEST_WINDOW:handle, ASV_TEST_APP_PID:String(session.process().pid), ASV_TEST_KEYS:chords}
    });
  }
  const {stdout} = await press();
  const interactive = !stdout.startsWith('ARM64 runner could not foreground ASV:');
  if (!interactive) console.log(stdout.trim(), 'Checking installed menu actions and renderer keyboard input.');
  async function probe(operation, group = '', item = '') {
    const script = String.raw`
      $ErrorActionPreference = 'Stop'
      [Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)
      Add-Type -Path $env:ASV_TEST_PROBE,$env:ASV_TEST_CONTRAST -ReferencedAssemblies System,System.Drawing,System.Windows.Forms,Accessibility
      $hwnd = [IntPtr][long]$env:ASV_TEST_WINDOW
      switch ($env:ASV_TEST_OPERATION) {
        Inspect  { [NativeMenuProbe]::Inspect($hwnd) }
        Contrast { [NativeMenuProbe]::InspectContrast($hwnd) }
        Cancel   { [NativeMenuProbe]::Cancel($hwnd) }
        Navigate { [NativeMenuProbe]::Navigate($hwnd,$env:ASV_TEST_SETTINGS_NAME) }
        Select   { [NativeMenuProbe]::Select($hwnd,$env:ASV_TEST_GROUP,$env:ASV_TEST_ITEM) }
      }`;
    const {stdout} = await run('powershell.exe', ['-NoProfile','-NonInteractive','-Command',script], {
      timeout: 30000, windowsHide:true, env:{...process.env, ASV_TEST_PROBE:probeSource, ASV_TEST_CONTRAST:contrastSource, ASV_TEST_WINDOW:handle,
        ASV_TEST_OPERATION:operation, ASV_TEST_GROUP:group, ASV_TEST_ITEM:item, ASV_TEST_SETTINGS_NAME:'設定'}
    });
    if (stdout.trim()) console.log(stdout.trim());
  }
  async function verify() {
    console.log('Checking placement and contents of the installed Windows menu bar.');
    await probe('Inspect');
    if (interactive) {
      console.log('Checking real Alt, Down, first MSAA focus, and lateral menu navigation.');
      await probe('Navigate');
      if (process.env.GITHUB_ACTIONS === 'true' && process.env.RUNNER_ENVIRONMENT === 'github-hosted')
        await probe('Contrast');
    }
    await exerciseCommands();
  }
  async function expectSize(value) {
    await page.waitForFunction(expected => Number(document.getElementById('size').value) === expected, value);
  }
  async function select(group, item, ...strokes) {
    if (interactive) return press(...strokes);
    return probe('Select',group,item);
  }
  async function exerciseCommands() {
    console.log('Checking File/Settings by ' + (interactive ? 'Windows keystrokes.' : 'native Windows command.'));
    const before = await page.evaluate(() => ({
      size:Number(document.getElementById('size').value), focus:document.activeElement.id,
      lookupHidden:document.getElementById('lookup').hidden
    }));
    const settings = page.locator('#settings');
    assert.ok(await settings.isHidden() && await page.locator('#feedback').isHidden());
    await select('F', 'S', 'Alt', 'Down', 'Enter');
    await settings.waitFor();
    if (interactive) await press('Escape'); else await page.keyboard.press('Escape');
    await settings.waitFor({state:'hidden'});
    console.log('Checking Help/Updates, then the Study and View access keys.');
    // Make a real trip through the update dialog, using a fixture feed and no install.
    await session.evaluate(({BrowserWindow}) => {
      const ipc = BrowserWindow.getAllWindows()[0].webContents.ipc;
      globalThis.menuUpdateChecks = 0;
      ipc.handle('updates:check', () => {
        globalThis.menuUpdateChecks++;
        return {status:'available',message:'テスト用の更新があります。'};
      });
    });
    try {
      await select('H', 'U', 'Alt+H', 'U');
      await page.waitForFunction(() => document.activeElement.id === 'update-state' &&
        document.activeElement.textContent === 'テスト用の更新があります。');
      assert.ok(await page.locator('#apply-update').isVisible());
      assert.equal(await session.evaluate(() => globalThis.menuUpdateChecks), 1);
      await page.keyboard.press('Escape');
      await settings.waitFor({state:'hidden'});
    } finally {
      await session.evaluate(({BrowserWindow}) => {
        BrowserWindow.getAllWindows()[0].webContents.ipc.removeHandler('updates:check');
        delete globalThis.menuUpdateChecks;
      });
    }
    await select('H', 'F', 'Alt+H', 'F');
    const feedback = page.locator('#asv-feedback-dialog');
    await feedback.waitFor();
    assert.equal(await feedback.locator('[name=category]').inputValue(), 'request');
    assert.equal(await feedback.locator('[name=serial]').inputValue(), '');
    await page.keyboard.press('Escape');
    await feedback.waitFor({state:'detached'});
    await select('S', 'F', 'Alt+S', 'F');
    await page.waitForFunction(() => document.activeElement.id === 'search');
    assert.equal(await page.locator('#search').inputValue(), '');
    await select('V', 'I', 'Alt+V', 'I');
    await expectSize(before.size + 2);
    await select('V', 'D', 'Alt+V', 'D');
    await expectSize(before.size);
    if (interactive) await press('Ctrl+Add'); else await page.keyboard.press('Control+NumpadAdd');
    assert.equal(Number(await page.locator('#size').inputValue()), before.size + 2, 'a shortcut must apply exactly one size step');
    await select('V', 'D', 'Alt+V', 'D');
    await expectSize(before.size);
    assert.ok(await page.locator('#feedback').isHidden());
    if (before.lookupHidden) await page.locator('#toggle-results').click();
    await page.evaluate(id => {
      if (id) document.getElementById(id).focus(); else document.activeElement.blur();
    }, before.focus);
    console.log(interactive ? 'Native Windows Alt menu, access keys and one-step font shortcut passed.' :
      'Installed Windows menu actions, Escape and one-step font shortcut passed without system-wide input.');
  }
  let timeout;
  try {
    await Promise.race([verify(), new Promise((_,reject) => {
      timeout = setTimeout(() => reject(new Error('Windows menu smoke test exceeded 90 seconds.')),90000);
    })]);
  } catch (error) {
    console.error('Windows menu smoke failed:', error);
    await probe('Cancel').catch(e => console.error(e.message));
    const child = session.process();
    if (child.exitCode === null) child.kill();
    throw error;
  } finally {
    clearTimeout(timeout);
  }
}
