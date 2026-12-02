using System;
using System.Drawing;
using System.Runtime.InteropServices;
using System.Threading;

public static partial class NativeMenuProbe {
    [StructLayout(LayoutKind.Sequential)] struct Contrast { public uint Size, Flags; public IntPtr Scheme; }
    [DllImport("user32", CharSet=CharSet.Unicode, SetLastError=true)]
    static extern bool SystemParametersInfo(uint action, uint size, ref Contrast value, uint options);
    [DllImport("user32")] static extern uint GetSysColor(int index);
    [DllImport("user32")] static extern bool SetSysColors(int count, int[] indices, uint[] colors);

    static Contrast ReadContrast() {
        var value = new Contrast {Size=(uint)Marshal.SizeOf(typeof(Contrast))};
        if (!SystemParametersInfo(0x42, value.Size, ref value, 0))
            throw new Exception("Cannot read Windows contrast settings: " + Marshal.GetLastWin32Error());
        return value;
    }

    static void SetContrast(Contrast value, string scheme) {
        value.Scheme = Marshal.StringToHGlobalUni(scheme);
        try {
            if (!SystemParametersInfo(0x43, value.Size, ref value, 2)) // SPIF_SENDCHANGE
                throw new Exception("Cannot set Windows contrast settings: " + Marshal.GetLastWin32Error());
        } finally { Marshal.FreeHGlobal(value.Scheme); }
    }

    static double Luminance(Color color) {
        return .2126 * Linear(color.R) + .7152 * Linear(color.G) + .0722 * Linear(color.B);
    }

    static double Linear(byte channel) {
        double value = channel / 255.0;
        return value <= .04045 ? value / 12.92 : Math.Pow((value + .055) / 1.055, 2.4);
    }

    static void InspectPixels(IntPtr hwnd, int itemIndex, bool selected) {
        Rect rect;
        if (!GetMenuItemRect(hwnd, GetMenu(hwnd), (uint)itemIndex, out rect))
            throw new Exception("Cannot get the on-screen position of menu " + itemIndex);
        // Read only the interior; borders and the Alt focus ring cannot count as text.
        using (var image = new Bitmap(rect.Right - rect.Left - 6, rect.Bottom - rect.Top - 6)) {
            using (var graphics = Graphics.FromImage(image))
                graphics.CopyFromScreen(rect.Left + 3, rect.Top + 3, 0, 0, image.Size);
            var histogram = new System.Collections.Generic.Dictionary<int,int>();
            int background = 0, maximum = 0;
            for (int y = 0; y < image.Height; y++)
                for (int x = 0; x < image.Width; x++) {
                    int rgb = image.GetPixel(x,y).ToArgb();
                    int count;
                    histogram.TryGetValue(rgb, out count);
                    histogram[rgb] = ++count;
                    if (count > maximum) { maximum = count; background = rgb; }
                }
            double bg = Luminance(Color.FromArgb(background)), highest = 1;
            int ink = 0, inkRows = 0;
            for (int y = 0; y < image.Height; y++) {
                int previous = ink;
                for (int x = 0; x < image.Width; x++) {
                    double sample = Luminance(image.GetPixel(x,y));
                    double ratio = (Math.Max(bg,sample) + .05) / (Math.Min(bg,sample) + .05);
                    if (ratio >= 4.5) { ink++; highest = Math.Max(highest,ratio); }
                }
                if (ink > previous) inkRows++;
            }
            Console.WriteLine("Contrast menu[{0}] selected={1}, background=#{2:X6}, text pixels={3}, rows={4}, peak={5:F1}:1",
                itemIndex, selected, background & 0xffffff, ink, inkRows, highest);
            if ((!selected && bg > .1) || ink < 15 || inkRows < 4)
                throw new Exception("Menu label is not legible on its contrast-theme background.");
        }
    }

    // Run only on a disposable GitHub-hosted interactive runner. Never change a developer's desktop.
    public static void InspectContrast(IntPtr hwnd) {
        if (Environment.GetEnvironmentVariable("RUNNER_ENVIRONMENT") != "github-hosted" ||
            Environment.GetEnvironmentVariable("GITHUB_ACTIONS") != "true")
            throw new Exception("The OS palette test requires a GitHub-hosted runner.");
        Contrast original = ReadContrast(), dark = original;
        string scheme = Marshal.PtrToStringUni(original.Scheme);
        // WINDOW/WINDOWTEXT, 3DFACE/BTNTEXT, MENU/MENUTEXT, MENUBAR, HIGHLIGHT/HIGHLIGHTTEXT/MENUHILIGHT.
        int[] indices = {5,8,15,18,4,7,30,13,14,29};
        uint[] palette = {0,0xffffff,0,0xffffff,0,0xffffff,0,0x00ffff,0,0x00ffff};
        uint[] savedColors = Array.ConvertAll(indices, GetSysColor);
        uint pid;
        GetWindowThreadProcessId(hwnd, out pid);
        try {
            dark.Flags |= 1;
            SetContrast(dark, "High Contrast Black");
            Await(delegate { return (ReadContrast().Flags & 1) != 0; }, "Windows high contrast");
            Thread.Sleep(500);
            if (!SetSysColors(indices.Length, indices, palette)) throw new Exception("Cannot apply the inverted OS palette.");
            Thread.Sleep(500);
            Console.WriteLine("High contrast on. Window #{0:X6}, text #{1:X6}, menu #{2:X6}, text #{3:X6}.",
                GetSysColor(5), GetSysColor(8), GetSysColor(4), GetSysColor(7));
            IntPtr bar = GetMenu(hwnd);
            for (int i = 0; i < GetMenuItemCount(bar); i++) InspectPixels(hwnd,i,false);
            Tap(pid, 0x12);
            ExpectHighlight(bar, "F");
            Thread.Sleep(120);
            InspectPixels(hwnd, Find(bar,"F"),true);
            Tap(pid, 0x1b);
        } finally {
            Cancel(hwnd);
            try { SetContrast(original,scheme); }
            finally {
                if (!SetSysColors(indices.Length, indices, savedColors)) throw new Exception("Cannot restore the OS palette.");
            }
        }
    }
}
