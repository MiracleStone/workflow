using System.ComponentModel;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Microsoft.Win32.SafeHandles;

internal static class Program
{
    const uint JOB_ALL_ACCESS = 0x1f003f;
    const uint EXTENDED_STARTUPINFO_PRESENT = 0x80000;
    const uint CREATE_SUSPENDED = 4;
    const uint CREATE_NO_WINDOW = 0x08000000;
    const uint HANDLE_FLAG_INHERIT = 1;
    static readonly IntPtr JobListAttribute = (IntPtr)0x0002000D;
    [StructLayout(LayoutKind.Sequential)] struct Security { public int length; public IntPtr descriptor; public int inherit; }
    [StructLayout(LayoutKind.Sequential)]
    struct Startup
    {
        public int cb; public IntPtr reserved, desktop, title; public uint x, y, xs, ys, xc, yc, fill, flags;
        public short show, reserved2; public IntPtr reservedPtr, stdin, stdout, stderr;
    }
    [StructLayout(LayoutKind.Sequential)] struct StartupEx { public Startup startup; public IntPtr attributes; }
    [StructLayout(LayoutKind.Sequential)] struct ProcessInfo { public IntPtr process, thread; public uint pid, tid; }
    [StructLayout(LayoutKind.Sequential)]
    struct BasicLimits
    {
        public long processTime, jobTime; public uint flags; public UIntPtr min, max; public uint active;
        public UIntPtr affinity; public uint priority, scheduling;
    }
    [StructLayout(LayoutKind.Sequential)] struct Io { public ulong readOps, writeOps, otherOps, readBytes, writeBytes, otherBytes; }
    [StructLayout(LayoutKind.Sequential)] struct ExtendedLimits { public BasicLimits basic; public Io io; public UIntPtr processMemory, jobMemory, peakProcess, peakJob; }
    [StructLayout(LayoutKind.Sequential)] struct Accounting { public long a, b, c, d; public uint faults, total, active, terminated; }
    [StructLayout(LayoutKind.Sequential)] struct MemoryCounters { public uint cb, faults; public UIntPtr peak, working, pagedPeak, paged, nonPagedPeak, nonPaged, pagefile, pagefilePeak, privateUsage, privateWorking, sharedCommit; }
    [DllImport("psapi.dll", SetLastError = true)] static extern bool GetProcessMemoryInfo(IntPtr process, ref MemoryCounters counters, uint size);
    [DllImport("psapi.dll", SetLastError = true)] static extern bool QueryWorkingSet(IntPtr process, IntPtr buffer, uint size);
    [DllImport("kernel32.dll", EntryPoint = "QueryInformationJobObject", SetLastError = true)] static extern bool QueryProcessIds(IntPtr job, int cls, IntPtr info, uint length, IntPtr returned);
    [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode)] static extern IntPtr CreateJobObject(IntPtr attrs, string name);
    [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode)] static extern IntPtr OpenJobObject(uint access, bool inherit, string name);
    [DllImport("kernel32.dll", SetLastError = true)] static extern bool SetInformationJobObject(IntPtr job, int cls, ref ExtendedLimits info, uint length);
    [DllImport("kernel32.dll", SetLastError = true)] static extern bool QueryInformationJobObject(IntPtr job, int cls, out Accounting info, uint length, IntPtr returned);
    [DllImport("kernel32.dll", SetLastError = true)] static extern bool TerminateJobObject(IntPtr job, uint code);
    [DllImport("kernel32.dll", SetLastError = true)] static extern bool InitializeProcThreadAttributeList(IntPtr list, int count, uint flags, ref IntPtr size);
    [DllImport("kernel32.dll", SetLastError = true)] static extern bool UpdateProcThreadAttribute(IntPtr list, uint flags, IntPtr attribute, IntPtr value, IntPtr size, IntPtr previous, IntPtr returned);
    [DllImport("kernel32.dll")] static extern void DeleteProcThreadAttributeList(IntPtr list);
    [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode)] static extern bool CreateProcess(string app, StringBuilder command, IntPtr pa, IntPtr ta, bool inherit, uint flags, IntPtr env, string cwd, ref StartupEx startup, out ProcessInfo info);
    [DllImport("kernel32.dll", SetLastError = true)] static extern bool CreatePipe(out IntPtr read, out IntPtr write, ref Security sa, uint size);
    [DllImport("kernel32.dll", SetLastError = true)] static extern bool SetHandleInformation(IntPtr handle, uint mask, uint flags);
    [DllImport("kernel32.dll")] static extern bool CloseHandle(IntPtr handle);
    [DllImport("kernel32.dll", SetLastError = true)] static extern uint ResumeThread(IntPtr thread);
    [DllImport("kernel32.dll")] static extern uint WaitForSingleObject(IntPtr handle, uint ms);
    [DllImport("kernel32.dll")] static extern bool GetExitCodeProcess(IntPtr process, out uint code);

    static void Check(bool ok) { if (!ok) throw new Win32Exception(Marshal.GetLastWin32Error()); }
    static string Quote(string s) => "\"" + System.Text.RegularExpressions.Regex.Replace(s, "(\\\\*)\"", "$1$1\\\"").TrimEnd('\\') + new string('\\', s.Reverse().TakeWhile(c => c == '\\').Count() * 2) + "\"";
    static void Write(string path, object value)
    {
        string temp = path + ".pending";
        using (var stream = new FileStream(temp, FileMode.Create, FileAccess.Write, FileShare.None, 4096, FileOptions.WriteThrough))
        {
            JsonSerializer.Serialize(stream, value); stream.Flush(true);
        }
        File.Move(temp, path, true);
    }
    static (long Bytes, int Entries) Inventory(string root, int limit)
    {
        root = Path.GetFullPath(root);
        var pending = new Stack<string>();
        pending.Push(root);
        long bytes = 0;
        int entries = 0;
        var options = new EnumerationOptions { AttributesToSkip = 0, IgnoreInaccessible = false };
        while (pending.TryPop(out string? directory))
        {
            FileAttributes attributes;
            try { attributes = File.GetAttributes(directory); }
            catch (FileNotFoundException) when (directory != root) { continue; }
            catch (DirectoryNotFoundException) when (directory != root) { continue; }
            if ((attributes & FileAttributes.ReparsePoint) != 0)
            {
                if (directory == root) throw new InvalidOperationException("inventory_reparse");
                continue;
            }
            if ((attributes & FileAttributes.Directory) == 0) throw new IOException();
            try
            {
                foreach (var info in new DirectoryInfo(directory).EnumerateFileSystemInfos("*", options))
                {
                    if (++entries > limit) throw new InvalidOperationException("inventory_limit");
                    if ((info.Attributes & FileAttributes.ReparsePoint) != 0) continue;
                    if (info is DirectoryInfo) pending.Push(info.FullName);
                    else if (info is FileInfo file)
                    {
                        try { bytes = checked(bytes + file.Length); }
                        catch (FileNotFoundException) { }
                        catch (DirectoryNotFoundException) { }
                    }
                }
            }
            catch (DirectoryNotFoundException) when (directory != root) { }
        }
        return (bytes, entries);
    }
    static async Task<int> Main(string[] args)
    {
        if (!OperatingSystem.IsWindows()) return 70;
        try
        {
            if (args[0] is "inventory" or "maintenance-inventory" or "retained-inventory")
            {
                int limit;
                string[] roots;
                string kind;
                if (args[0] == "inventory")
                {
                    if (args.Length != 3 || !int.TryParse(args[2], out limit) || limit < 1 || limit > 100000) return 71;
                    roots = [args[1]];
                    kind = "inventory";
                }
                else
                {
                    if (args.Length != 3) return 71;
                    roots = [args[1], args[2]];
                    kind = args[0];
                    limit = kind == "retained-inventory" ? 1048576 : 262144;
                }
                try
                {
                    long bytes = 0;
                    int entries = 0;
                    foreach (string root in roots)
                    {
                        var result = Inventory(root, limit - entries);
                        bytes = checked(bytes + result.Bytes);
                        entries += result.Entries;
                    }
                    Console.WriteLine(JsonSerializer.Serialize(new { kind, bytes, entries }));
                    return 0;
                }
                catch (InvalidOperationException error) when (error.Message is "inventory_limit" or "inventory_reparse")
                {
                    Console.WriteLine(JsonSerializer.Serialize(new { kind = "inventory-error", code = error.Message }));
                    return 71;
                }
            }
            if (args[0] == "host-lock")
            {
                using var owner = new Mutex(true, "Global\\AgentsTeamHost-" + args[1], out bool created);
                bool held = created;
                if (!created) { try { held = owner.WaitOne(0); } catch (AbandonedMutexException) { held = true; } }
                if (!held) return 75;
                Console.WriteLine("owned"); Console.Out.Flush();
                try { Console.OpenStandardInput().CopyTo(Stream.Null); } finally { owner.ReleaseMutex(); }
                return 0;
            }
            if (args[0] == "inspect" || args[0] == "fence" || args[0] == "observe")
            {
                using var fence = args[0] == "fence" ? new Mutex(false, "Local\\AgentsTeamLaunch-" + args[2]) : null;
                if (fence != null) { try { if (!fence.WaitOne(5000)) return 73; } catch (AbandonedMutexException) { } }
                string inspectName = args[0] == "fence" ? "Local\\AgentsTeam-" + args[2] : args[1];
                if (fence != null) { Directory.CreateDirectory(args[1]); Write(Path.Combine(args[1], "cancel.json"), new { token = args[2] }); }
                IntPtr opened = OpenJobObject(JOB_ALL_ACCESS, false, inspectName);
                if (opened == IntPtr.Zero)
                {
                    int error = Marshal.GetLastWin32Error();
                    Console.WriteLine(JsonSerializer.Serialize(new { kind = error == 2 ? "absent" : "uncertain", error }));
                    return error == 2 ? 0 : 71;
                }
                try
                {
                    if (fence != null) { Check(TerminateJobObject(opened, 125)); for (int i = 0; i < 100; i++) { Check(QueryInformationJobObject(opened, 1, out var pending, (uint)Marshal.SizeOf<Accounting>(), IntPtr.Zero)); if (pending.active == 0) break; Thread.Sleep(50); } }
                    Check(QueryInformationJobObject(opened, 1, out var count, (uint)Marshal.SizeOf<Accounting>(), IntPtr.Zero));
                    if (args[0] == "observe")
                    {
                        IntPtr ids = Marshal.AllocHGlobal(8 + 4096 * IntPtr.Size);
                        ulong memory = 0;
                        try
                        {
                            Check(QueryProcessIds(opened, 3, ids, (uint)(8 + 4096 * IntPtr.Size), IntPtr.Zero));
                            int listed = Marshal.ReadInt32(ids, 4); if (listed > 4096) throw new InvalidOperationException();
                            for (int i = 0; i < listed; i++)
                            {
                                int pid = checked((int)Marshal.ReadIntPtr(ids, 8 + i * IntPtr.Size).ToInt64());
                                try
                                {
                                    using var proc = Process.GetProcessById(pid); var counters = new MemoryCounters { cb = (uint)Marshal.SizeOf<MemoryCounters>() }; Check(GetProcessMemoryInfo(proc.Handle, ref counters, counters.cb));
                                    ulong privateBytes = counters.privateWorking.ToUInt64();
                                    if (privateBytes == 0 && counters.working.ToUInt64() > 0)
                                    {
                                        ulong pages = counters.working.ToUInt64() / (ulong)Environment.SystemPageSize + 4096;
                                        if (pages > 4194304) throw new InvalidOperationException();
                                        int bytes = checked((int)((pages + 1) * (ulong)IntPtr.Size)); IntPtr working = Marshal.AllocHGlobal(bytes);
                                        try { Check(QueryWorkingSet(proc.Handle, working, (uint)bytes)); long pageCount = Marshal.ReadIntPtr(working).ToInt64(); if (pageCount < 0 || pageCount > (long)pages) throw new InvalidOperationException(); for (int page = 0; page < pageCount; page++) { ulong block = unchecked((ulong)Marshal.ReadIntPtr(working, IntPtr.Size * (page + 1)).ToInt64()); if ((block & 256) == 0) privateBytes += (ulong)Environment.SystemPageSize; } }
                                        finally { Marshal.FreeHGlobal(working); }
                                    }
                                    memory += privateBytes;
                                }
                                catch (ArgumentException) { }
                            }
                        }
                        finally { Marshal.FreeHGlobal(ids); }
                        Console.WriteLine(JsonSerializer.Serialize(new { kind = "observation", memoryBytes = memory, cpu100ns = count.a + count.b, active = count.active }));
                    }
                    else Console.WriteLine(JsonSerializer.Serialize(new { kind = count.active == 0 ? "empty" : "active", active = count.active }));
                }
                finally { CloseHandle(opened); }
                return 0;
            }
            string receipt = args[0], token = args[1], cwd = args[2], executable = args[3];
            Directory.CreateDirectory(receipt);
            using var launchLock = new Mutex(false, "Local\\AgentsTeamLaunch-" + token);
            try { if (!launchLock.WaitOne(5000)) return 73; } catch (AbandonedMutexException) { }
            if (File.Exists(Path.Combine(receipt, "cancel.json"))) return 74;
            string name = "Local\\AgentsTeam-" + token;
            IntPtr job = CreateJobObject(IntPtr.Zero, name);
            Check(job != IntPtr.Zero);
            if (Marshal.GetLastWin32Error() == 183) throw new InvalidOperationException();
            IntPtr attrs = IntPtr.Zero, value = IntPtr.Zero;
            ProcessInfo child = default;
            try
            {
                var limits = new ExtendedLimits { basic = new BasicLimits { flags = 0x2000 } };
                Check(SetInformationJobObject(job, 9, ref limits, (uint)Marshal.SizeOf<ExtendedLimits>()));
                IntPtr size = IntPtr.Zero;
                InitializeProcThreadAttributeList(IntPtr.Zero, 1, 0, ref size);
                attrs = Marshal.AllocHGlobal(size); Check(InitializeProcThreadAttributeList(attrs, 1, 0, ref size));
                value = Marshal.AllocHGlobal(IntPtr.Size); Marshal.WriteIntPtr(value, job);
                Check(UpdateProcThreadAttribute(attrs, 0, JobListAttribute, value, (IntPtr)IntPtr.Size, IntPtr.Zero, IntPtr.Zero));
                var sa = new Security { length = Marshal.SizeOf<Security>(), inherit = 1 };
                Check(CreatePipe(out var childIn, out var parentIn, ref sa, 0));
                Check(CreatePipe(out var parentOut, out var childOut, ref sa, 0));
                Check(CreatePipe(out var parentError, out var childError, ref sa, 0));
                Check(SetHandleInformation(parentIn, HANDLE_FLAG_INHERIT, 0));
                Check(SetHandleInformation(parentOut, HANDLE_FLAG_INHERIT, 0));
                Check(SetHandleInformation(parentError, HANDLE_FLAG_INHERIT, 0));
                var startup = new StartupEx { startup = new Startup { cb = Marshal.SizeOf<StartupEx>(), flags = 0x100, stdin = childIn, stdout = childOut, stderr = childError }, attributes = attrs };
                string command = string.Join(" ", new[] { executable }.Concat(args.Skip(4)).Select(Quote));
                Check(CreateProcess(executable, new StringBuilder(command), IntPtr.Zero, IntPtr.Zero, true, EXTENDED_STARTUPINFO_PRESENT | CREATE_SUSPENDED | CREATE_NO_WINDOW, IntPtr.Zero, cwd, ref startup, out child));
                CloseHandle(childIn); CloseHandle(childOut); CloseHandle(childError);
                using var process = Process.GetProcessById((int)child.pid);
                Write(Path.Combine(receipt, "birth.json"), new { token, jobName = name, pid = child.pid, creationTime = process.StartTime.ToUniversalTime().ToString("O"), supervisorPid = Environment.ProcessId, atomicJobList = true });
                Check(ResumeThread(child.thread) != uint.MaxValue);
                launchLock.ReleaseMutex();
                using var input = new FileStream(new SafeFileHandle(parentIn, true), FileAccess.Write, 4096, false);
                using var output = new FileStream(new SafeFileHandle(parentOut, true), FileAccess.Read, 4096, false);
                using var errors = new FileStream(new SafeFileHandle(parentError, true), FileAccess.Read, 4096, false);
                _ = Task.Run(async () => { try { await Console.OpenStandardInput().CopyToAsync(input); } catch { } finally { TerminateJobObject(job, 125); } });
                var drainOut = Task.Run(async () => { try { await output.CopyToAsync(Console.OpenStandardOutput()); } catch { } });
                _ = Task.Run(async () => { try { await errors.CopyToAsync(Stream.Null); } catch { } });
                await Task.Run(() => WaitForSingleObject(child.process, uint.MaxValue));
                GetExitCodeProcess(child.process, out uint exitCode);
                Check(TerminateJobObject(job, exitCode));
                for (int i = 0; i < 100; i++)
                {
                    Check(QueryInformationJobObject(job, 1, out var count, (uint)Marshal.SizeOf<Accounting>(), IntPtr.Zero));
                    if (count.active == 0)
                    {
                        Write(Path.Combine(receipt, "exit.json"), new { token, jobName = name, kind = "empty-job", exitCode, at = DateTime.UtcNow.ToString("O") });
                        await drainOut; return 0;
                    }
                    await Task.Delay(50);
                }
                return 72;
            }
            finally
            {
                if (child.thread != IntPtr.Zero) CloseHandle(child.thread);
                if (child.process != IntPtr.Zero) CloseHandle(child.process);
                CloseHandle(job);
                if (attrs != IntPtr.Zero) { DeleteProcThreadAttributeList(attrs); Marshal.FreeHGlobal(attrs); }
                if (value != IntPtr.Zero) Marshal.FreeHGlobal(value);
            }
        }
        catch { Console.Error.WriteLine("supervisor_capability_failure"); return 70; }
    }
}
