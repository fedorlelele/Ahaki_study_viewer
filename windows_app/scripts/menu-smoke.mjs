import assert from 'node:assert/strict';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';

const run = promisify(execFile);
// Send through Windows so the OS menu and the renderer both see ordinary keyboard input.
const sendKeys = String.raw`
$ErrorActionPreference = 'Stop'
Add-Type -Name Keyboard -Namespace AsvTest -MemberDefinition @'
[DllImport("user32.dll")] public static extern IntPtr GetForegroundWindow();
[DllImport("user32.dll")] public static extern void keybd_event(byte key, byte scan, uint flags, UIntPtr extra);
'@
$target = [long]$env:ASV_TEST_WINDOW
if ([AsvTest.Keyboard]::GetForegroundWindow().ToInt64() -ne $target) {
  $shell = New-Object -ComObject WScript.Shell
  [void]$shell.AppActivate([int]$env:ASV_TEST_APP_PID)
  Start-Sleep -Milliseconds 250
}
if ([AsvTest.Keyboard]::GetForegroundWindow().ToInt64() -ne $target) {
  throw 'ASV must be the foreground window before sending keys.'
}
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
  const keys = {Alt:18, Down:40, Enter:13, Escape:27, Ctrl:17, Add:107, S:83, F:70, V:86, I:73, D:68};
  async function press(...strokes) {
    const chords = strokes.map(stroke => stroke.split('+').map(key => {
      assert.ok(Object.hasOwn(keys, key), 'Unknown test key ' + key);
      return keys[key];
    }).join(',')).join(' ');
    await run('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', sendKeys], {
      timeout: 30000, windowsHide: true,
      env: {...process.env, ASV_TEST_WINDOW:handle, ASV_TEST_APP_PID:String(session.process().pid), ASV_TEST_KEYS:chords}
    });
  }
  const before = await page.evaluate(() => ({
    size:Number(document.getElementById('size').value), focus:document.activeElement.id,
    lookupHidden:document.getElementById('lookup').hidden
  }));
  const settings = page.locator('#settings');
  assert.ok(await settings.isHidden() && await page.locator('#feedback').isHidden());
  await press('Alt', 'Down', 'Enter');
  await settings.waitFor();
  await press('Escape');
  await settings.waitFor({state:'hidden'});
  await press('Alt+S', 'F');
  await page.waitForFunction(() => document.activeElement.id === 'search');
  assert.equal(await page.locator('#search').inputValue(), '');
  await press('Alt+V', 'I');
  assert.equal(Number(await page.locator('#size').inputValue()), before.size + 2);
  await press('Alt+V', 'D');
  assert.equal(Number(await page.locator('#size').inputValue()), before.size);
  await press('Ctrl+Add');
  assert.equal(Number(await page.locator('#size').inputValue()), before.size + 2, 'a shortcut must apply exactly one size step');
  await press('Alt+V', 'D');
  assert.equal(Number(await page.locator('#size').inputValue()), before.size);
  assert.ok(await page.locator('#feedback').isHidden());
  if (before.lookupHidden) await page.locator('#toggle-results').click();
  await page.evaluate(id => {
    if (id) document.getElementById(id).focus(); else document.activeElement.blur();
  }, before.focus);
  console.log('Native Windows Alt menu, access keys and one-step font shortcut passed.');
}
