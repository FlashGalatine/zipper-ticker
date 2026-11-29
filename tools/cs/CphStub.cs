// A stand-in for the `CPH` object Streamer.bot gives an Execute C# Code sub-action.
// It lets verify-cs.mjs compile the REAL actions/*.cs with the Windows C# compiler and
// run their logic outside Streamer.bot. It implements only the calls Zipper's actions
// make (TryGetArg, GetGlobalVar, SetGlobalVar, LogInfo, LogWarn, WebsocketBroadcastJson,
// and Wait, which only Ticker Sidecar Start calls), and only what mscorlib offers,
// because that is all Streamer.bot references by default.
//
// This is not Streamer.bot: it proves the C# compiles as C# 5 and that its logic does
// what the checks expect. It does not prove Streamer.bot's own compiler accepts it.
// TryGetArg converts a value as Convert.ChangeType does (a Boolean read as a string is
// "True"); that Streamer.bot converts a trigger's Boolean and Int32 arguments the same
// way was not checked. With StrictStringReads on, TryGetArg<string> of a value that is not
// a string gives nothing instead (false, null), the other way Streamer.bot might behave.
// verify-cs.mjs runs every row of the table that passes a Boolean or an Int32 both ways
// (review of Sprint 12, finding 17), so a plain TryGetArg<string> read of such an argument,
// put back where Ticker Announce's Arg() or Ticker Command's `value` read an object and
// turn it into text, fails a check. What Streamer.bot itself does is still not known: only
// the gift-sub and gift-bomb pass in Streamer.bot itself shows that the action reads those
// arguments.
//
// Built from Timbre's tools/cs/CphStub.cs, with three more hooks: reading one named
// argument can be made to throw (Ticker Command and Ticker Announce never write a
// global, so the SetGlobalVar hook alone could not reach their catch blocks), every
// broadcast can be made to throw (to reach the try round the broadcast inside a catch),
// and string reads can be made strict (StrictStringReads, above).

using System;
using System.Collections.Generic;
using System.Globalization;

public class CphStub
{
    public const string DefaultThrowText = "stub: this call was made to fail";

    public Dictionary<string, string> Globals = new Dictionary<string, string>();
    public Dictionary<string, object> Args = new Dictionary<string, object>();
    public List<string> Warnings = new List<string>();
    public List<string> Infos = new List<string>();
    public List<string> Broadcasts = new List<string>();
    public string ThrowOnSetKey = null;  // a global whose write throws
    public string ThrowOnArg = null;     // an argument whose read throws
    public bool ThrowOnBroadcast = false; // every broadcast throws
    public bool StrictStringReads = false; // TryGetArg<string> of a value that is not a string gives nothing
    public string ThrowText = DefaultThrowText;

    public T GetGlobalVar<T>(string name, bool persisted = true)
    {
        string v;
        if (!Globals.TryGetValue(name, out v)) return default(T);
        return (T)Convert.ChangeType(v, typeof(T), CultureInfo.InvariantCulture);
    }

    public void SetGlobalVar(string name, object value, bool persisted = true)
    {
        if (ThrowOnSetKey != null && name == ThrowOnSetKey) throw new InvalidOperationException(ThrowText);
        Globals[name] = Convert.ToString(value, CultureInfo.InvariantCulture);
    }

    public bool TryGetArg<T>(string name, out T value)
    {
        if (ThrowOnArg != null && name == ThrowOnArg) throw new InvalidOperationException(ThrowText);
        object o;
        if (Args.TryGetValue(name, out o) && o != null)
        {
            if (StrictStringReads && typeof(T) == typeof(string) && !(o is string))
            {
                value = default(T);
                return false;
            }
            value = (T)Convert.ChangeType(o, typeof(T), CultureInfo.InvariantCulture);
            return true;
        }
        value = default(T);
        return false;
    }

    public void LogInfo(string message) { Infos.Add(message); }
    public void LogWarn(string message) { Warnings.Add(message); }
    public void WebsocketBroadcastJson(string json)
    {
        if (ThrowOnBroadcast) throw new InvalidOperationException(ThrowText);
        Broadcasts.Add(json);
    }

    // Ticker Sidecar Start waits between its port probes. verify-cs.mjs runs a copy of it
    // (on ports and a folder of its own, never the sidecar's), so this really waits.
    public void Wait(int milliseconds) { System.Threading.Thread.Sleep(milliseconds); }
}
