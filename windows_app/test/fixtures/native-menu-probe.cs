// Runs in a separate Windows process, as an assistive technology client would.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Windows.Forms;
using Accessibility;

public static partial class NativeMenuProbe {
    const uint ByPosition = 0x400, Highlighted = 0x80, FocusEvent = 0x8005;
    [DllImport("user32")] static extern IntPtr GetMenu(IntPtr hwnd);
    [StructLayout(LayoutKind.Sequential)] struct Point { public int X, Y; }
    [StructLayout(LayoutKind.Sequential)] struct Rect { public int Left, Top, Right, Bottom; }
    [DllImport("user32")] static extern bool GetMenuItemRect(IntPtr hwnd, IntPtr menu, uint position, out Rect item);
    [DllImport("user32")] static extern bool GetWindowRect(IntPtr hwnd, out Rect window);
    [DllImport("user32")] static extern bool ClientToScreen(IntPtr hwnd, ref Point p);
    [DllImport("user32")] static extern IntPtr GetSubMenu(IntPtr menu, int index);
    [DllImport("user32")] static extern int GetMenuItemCount(IntPtr menu);
    [DllImport("user32", CharSet=CharSet.Unicode)] static extern int GetMenuString(IntPtr menu, uint index, StringBuilder text, int capacity, uint flags);
    [DllImport("user32")] static extern uint GetMenuState(IntPtr menu, uint index, uint flags);
    [DllImport("user32")] static extern uint GetMenuItemID(IntPtr menu, int index);
    [DllImport("user32")] static extern bool PostMessage(IntPtr hwnd, uint message, UIntPtr wParam, IntPtr lParam);
    [DllImport("user32")] static extern IntPtr GetForegroundWindow();
    [DllImport("user32")] static extern uint GetWindowThreadProcessId(IntPtr hwnd, out uint pid);
    [DllImport("user32")] static extern void keybd_event(byte key, byte scan, uint flags, UIntPtr extra);

    delegate void EventProc(IntPtr hook, uint kind, IntPtr hwnd, int objectId, int childId, uint thread, uint time);
    [DllImport("user32")] static extern IntPtr SetWinEventHook(uint first, uint last, IntPtr module, EventProc callback, uint pid, uint thread, uint flags);
    [DllImport("user32")] static extern bool UnhookWinEvent(IntPtr hook);
    [DllImport("oleacc")] static extern int AccessibleObjectFromEvent(IntPtr hwnd, int objectId, int childId,
        [MarshalAs(UnmanagedType.Interface)] out IAccessible accessible, [MarshalAs(UnmanagedType.Struct)] out object child);

    static int IndexOf(IntPtr menu, string accessKey) {
        for (int i = 0; i < GetMenuItemCount(menu); i++) {
            var name = new StringBuilder(256);
            GetMenuString(menu, (uint)i, name, name.Capacity, ByPosition);
            if (name.ToString().IndexOf("(&" + accessKey + ")", StringComparison.OrdinalIgnoreCase) >= 0) return i;
        }
        return -1;
    }

    static int Find(IntPtr menu, string accessKey) {
        int index = IndexOf(menu, accessKey);
        if (index < 0) throw new Exception("Missing native menu item with access key " + accessKey);
        return index;
    }

    static IntPtr Group(IntPtr hwnd, string accessKey) {
        IntPtr bar = GetMenu(hwnd);
        if (bar == IntPtr.Zero) throw new Exception("The ASV window has no Windows menu bar.");
        return GetSubMenu(bar, Find(bar, accessKey));
    }

    public static void Inspect(IntPtr hwnd) {
        var file = Group(hwnd, "F");
        if (Find(file, "S") != 0 || Find(file, "X") != GetMenuItemCount(file) - 1)
            throw new Exception("Expected Settings first and Exit last in File.");
        if (IndexOf(file, "U") >= 0) throw new Exception("The update check must appear only in Help.");
        Find(Group(hwnd, "H"), "U");
        Group(hwnd, "E");
        var client = new Point();
        Rect window, item;
        if (!GetWindowRect(hwnd, out window) || !ClientToScreen(hwnd, ref client) ||
            !GetMenuItemRect(hwnd, GetMenu(hwnd), 0, out item) || item.Right <= item.Left || item.Bottom <= item.Top ||
            item.Left < window.Left || item.Right > window.Right || item.Top < window.Top || item.Bottom > client.Y + 1)
            throw new Exception("The File menu must be visible in the window above the client area.");
    }

    // Headless ARM runners can address a menu command on this HWND without sending keys to another app.
    public static void Select(IntPtr hwnd, string groupKey, string itemKey) {
        var menu = Group(hwnd, groupKey);
        int at = Find(menu, itemKey);
        uint id = GetMenuItemID(menu, at);
        if ((GetMenuState(menu, (uint)at, ByPosition) & 3) != 0 || id == uint.MaxValue ||
            !PostMessage(hwnd, 0x0111, new UIntPtr(id), IntPtr.Zero))
            throw new Exception("Cannot invoke installed menu command " + groupKey + "/" + itemKey);
    }

    public static void Cancel(IntPtr hwnd) {
        PostMessage(hwnd, 0x001F, UIntPtr.Zero, IntPtr.Zero); // WM_CANCELMODE to this test window only.
    }

    static void Await(Func<bool> condition, string description) {
        var elapsed = Stopwatch.StartNew();
        do {
            Application.DoEvents();  // Out-of-context WinEvents are delivered on this thread.
            if (condition()) return;
            Thread.Sleep(15);
        } while (elapsed.ElapsedMilliseconds < 2500);
        throw new Exception("Timed out waiting for " + description);
    }

    static void Tap(uint pid, byte key) {
        uint foregroundPid;
        GetWindowThreadProcessId(GetForegroundWindow(), out foregroundPid);
        if (foregroundPid != pid) throw new Exception("ASV must have foreground input before pressing a key.");
        keybd_event(key, 0, 0, UIntPtr.Zero);
        Thread.Sleep(35);
        keybd_event(key, 0, 2, UIntPtr.Zero);
    }

    static void ExpectHighlight(IntPtr menu, string key) {
        uint item = (uint)Find(menu, key);
        Await(delegate {
            uint state = GetMenuState(menu, item, ByPosition);
            return state != uint.MaxValue && (state & Highlighted) != 0;
        }, "highlight of menu item " + key);
    }

    static void LeaveMenu(uint pid) {
        Tap(pid, 0x1b);  // Close the dropdown, then leave the bar if it still has focus.
        Thread.Sleep(100);
        Tap(pid, 0x1b);
        Thread.Sleep(150);
    }

    public static void Navigate(IntPtr hwnd, string settingsName) {
        IntPtr bar = GetMenu(hwnd), file = Group(hwnd, "F");
        uint pid;
        GetWindowThreadProcessId(hwnd, out pid);
        var focusNames = new List<string>();
        EventProc onFocus = delegate(IntPtr unused, uint kind, IntPtr source, int objId, int childId, uint thread, uint time) {
            try {
                IAccessible element;
                object child;
                if (AccessibleObjectFromEvent(source, objId, childId, out element, out child) == 0 && element != null &&
                    object.Equals(element.get_accRole(child), 12)) {  // ROLE_SYSTEM_MENUITEM
                    string name = element.get_accName(child);
                    if (name != null) focusNames.Add(name);
                }
            } catch (COMException) { /* Transient popup windows may already be closed. */ }
        };
        IntPtr hook = SetWinEventHook(FocusEvent, FocusEvent, IntPtr.Zero, onFocus, pid, 0, 0);
        if (hook == IntPtr.Zero) throw new Exception("Cannot listen for MSAA focus events from ASV.");
        try {
            Tap(pid, 0x12); // Alt alone
            ExpectHighlight(bar, "F");
            Tap(pid, 0x28); // Down
            ExpectHighlight(file, "S");
            try {
                Await(delegate { return focusNames.Exists(n => n.StartsWith(settingsName, StringComparison.Ordinal)); },
                    "MSAA focus naming Settings on the first Down");
            } finally {
                Console.WriteLine("MSAA menu focus after Alt, Down: " + string.Join(" | ", focusNames.ToArray()));
            }
            Tap(pid, 0x27); ExpectHighlight(bar, "E"); // Right on Settings
            Tap(pid, 0x25); ExpectHighlight(bar, "F"); // Left on Edit
            LeaveMenu(pid);
            // Re-enter from the document and reach Exit using the same arrows a learner uses.
            Tap(pid, 0x12); ExpectHighlight(bar, "F");
            Tap(pid, 0x28); ExpectHighlight(file, "S");
            Tap(pid, 0x28); ExpectHighlight(file, "X");
            Tap(pid, 0x27); ExpectHighlight(bar, "E"); // Right on Exit
            Tap(pid, 0x25); ExpectHighlight(bar, "F");
            LeaveMenu(pid);
        } finally {
            Cancel(hwnd);
            UnhookWinEvent(hook);
            GC.KeepAlive(onFocus);
        }
    }
}
