#!/usr/bin/env python3
"""Sync curated upstream Skynet Lua files from third_party/skynet into Core & Contrib embed trees,
mapping module paths and require targets from skynet / skynet.* to spacenet / spacenet.*.

Run with --check in CI to guarantee zero drift from transformed third_party/skynet sources.
"""
import argparse
import hashlib
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKYNET = ROOT / "third_party" / "skynet"

REQUIRE_RE = re.compile(
    r"""(\brequire\s*(?:\(\s*)?)(["'])skynet((?:\.[A-Za-z0-9_]+)*)\2"""
)

MANIFEST = {
    "assets/core/lua": [
        "lualib/loader.lua",
        "lualib/skynet.lua",
        "lualib/skynet/require.lua",
        "lualib/skynet/manager.lua",
        "lualib/skynet/coroutine.lua",
        "lualib/skynet/queue.lua",
        "lualib/skynet/datacenter.lua",
        "lualib/skynet/service.lua",
        "lualib/skynet/debug.lua",
        "lualib/skynet/harbor.lua",
        "service/bootstrap.lua",
        "service/launcher.lua",
        "service/cdummy.lua",
        "service/service_mgr.lua",
        "service/datacenterd.lua",
        "service/service_provider.lua",
        "service/service_cell.lua",
    ],
    "contrib/crypt/lua": [
        "lualib/md5.lua",
    ],
    "contrib/socket/lua": [
        "lualib/skynet/socket.lua",
        "lualib/skynet/socketchannel.lua",
        "lualib/skynet/dns.lua",
        "lualib/snax/gateserver.lua",
        "service/gate.lua",
    ],
    "contrib/sproto/lua": [
        "lualib/sproto.lua",
        "lualib/sprotoloader.lua",
    ],
    "contrib/share/lua": [
        "lualib/skynet/sharetable.lua",
        "lualib/skynet/datasheet/init.lua",
        "lualib/skynet/datasheet/builder.lua",
        "lualib/skynet/datasheet/dump.lua",
        "lualib/skynet/multicast.lua",
        "service/multicastd.lua",
    ],
    "contrib/cluster/lua": [
        "lualib/skynet/cluster.lua",
        "service/clusterd.lua",
        "service/clusteragent.lua",
        "service/clustersender.lua",
        "service/clusterproxy.lua",
    ],
}

# Deterministic per-file patches applied after skynet -> spacenet require rewriting
# to strip references to removed deprecated/unmaintained upstream modules (mqueue, snax)
# and fix upstream datasheet builder refcount leaks when consumers skip intermediate versions.
PATCHES: dict[str, list[tuple[str, str]]] = {
    "lualib/skynet.lua": [
        ("\tPTYPE_QUEUE = 8,\t-- used in deprecated mqueue, use skynet.queue instead\n", ""),
        ("\tPTYPE_SNAX = 11,\n", ""),
        (
            "local wakeup_queue = {}\nlocal sleep_session = {}\n",
            "local wakeup_queue = {}\nlocal sleep_session = {}\nlocal timer_session = {}\nlocal canceled_session = {}\n",
        ),
        (
            "\tlocal function auxtimeout_checkconflict(timeout)\n\t\tlocal session = cintcommand(\"TIMEOUT\", timeout)\n\t\tcheckconflict(session)\n\t\treturn session\n\tend",
            "\tlocal function auxtimeout_checkconflict(timeout)\n\t\tlocal session = cintcommand(\"TIMEOUT\", timeout)\n\t\tcheckconflict(session)\n\t\tif session then\n\t\t\ttimer_session[session] = true\n\t\tend\n\t\treturn session\n\tend",
        ),
        (
            "\tlocal function auxtimeout_checkrewind(timeout)\n\t\tlocal session = cintcommand(\"TIMEOUT\", timeout)\n\t\tif session and session > dangerzone_low and session <= dangerzone_up then\n\t\t\t-- enter dangerzone\n\t\t\tset_checkconflict(session)\n\t\tend\n\t\treturn session\n\tend",
            "\tlocal function auxtimeout_checkrewind(timeout)\n\t\tlocal session = cintcommand(\"TIMEOUT\", timeout)\n\t\tif session then\n\t\t\ttimer_session[session] = true\n\t\t\tif session > dangerzone_low and session <= dangerzone_up then\n\t\t\t\t-- enter dangerzone\n\t\t\t\tset_checkconflict(session)\n\t\t\tend\n\t\tend\n\t\treturn session\n\tend",
        ),
        (
            "\t\tif self._timeout then\n\t\t\tsession_id_coroutine[self._timeout] = \"BREAK\"\n\t\t\tself._timeout = nil\n\t\tend",
            "\t\tif self._timeout then\n\t\t\tlocal s = self._timeout\n\t\t\tself._timeout = nil\n\t\t\tif timer_session[s] and c.intcommand(\"CANCEL_TIMEOUT\", s) == 1 then\n\t\t\t\ttimer_session[s] = nil\n\t\t\t\tsession_id_coroutine[s] = nil\n\t\t\telse\n\t\t\t\tsession_id_coroutine[s] = \"BREAK\"\n\t\t\tend\n\t\tend",
        ),
        (
            "\t\t\t\tsession_id_coroutine[session] = \"BREAK\"\n\t\t\t\treturn suspend(co, coroutine_resume(co, false, \"BREAK\", nil, session))",
            "\t\t\t\tif canceled_session[session] then\n\t\t\t\t\tcanceled_session[session] = nil\n\t\t\t\t\tsession_id_coroutine[session] = nil\n\t\t\t\telse\n\t\t\t\t\tsession_id_coroutine[session] = \"BREAK\"\n\t\t\t\tend\n\t\t\t\treturn suspend(co, coroutine_resume(co, false, \"BREAK\", nil, session))",
        ),
        (
            "\tif watching_session[session] then\n\t\tsession_id_coroutine[session] = \"BREAK\"\n\t\twatching_session[session] = nil\n\telse\n\t\tsession_id_coroutine[session] = nil\n\tend",
            "\tif watching_session[session] then\n\t\tsession_id_coroutine[session] = \"BREAK\"\n\t\twatching_session[session] = nil\n\telseif timer_session[session] then\n\t\tif c.intcommand(\"CANCEL_TIMEOUT\", session) == 1 then\n\t\t\ttimer_session[session] = nil\n\t\t\tsession_id_coroutine[session] = nil\n\t\telse\n\t\t\tsession_id_coroutine[session] = \"BREAK\"\n\t\tend\n\telse\n\t\tcanceled_session[session] = nil\n\t\tsession_id_coroutine[session] = nil\n\tend",
        ),
        (
            "function skynet.wakeup(token)\n\tif sleep_session[token] then\n\t\ttinsert(wakeup_queue, token)\n\t\treturn true\n\tend\nend",
            "function skynet.wakeup(token)\n\tlocal session = sleep_session[token]\n\tif session then\n\t\tif timer_session[session] and c.intcommand(\"CANCEL_TIMEOUT\", session) == 1 then\n\t\t\ttimer_session[session] = nil\n\t\t\tcanceled_session[session] = true\n\t\tend\n\t\ttinsert(wakeup_queue, token)\n\t\treturn true\n\tend\nend",
        ),
        (
            "\tif prototype == 1 then\n\t\tlocal co = session_id_coroutine[session]",
            "\tif prototype == 1 then\n\t\ttimer_session[session] = nil\n\t\tlocal co = session_id_coroutine[session]",
        ),
    ],
    "service/service_mgr.lua": [
        ('local snax = require "spacenet.snax"\n', ""),
        (
            """function cmd.LAUNCH(service_name, subname, ...)
\tlocal realname = read_name(service_name)

\tif realname == "snaxd" then
\t\treturn waitfor(service_name.."."..subname, snax.rawnewservice, subname, ...)
\telse
\t\treturn waitfor(service_name, skynet.newservice, realname, subname, ...)
\tend
end

function cmd.QUERY(service_name, subname)
\tlocal realname = read_name(service_name)

\tif realname == "snaxd" then
\t\treturn waitfor(service_name.."."..subname)
\telse
\t\treturn waitfor(service_name)
\tend
end""",
            """function cmd.LAUNCH(service_name, subname, ...)
\tlocal realname = read_name(service_name)
\treturn waitfor(service_name, skynet.newservice, realname, subname, ...)
end

function cmd.QUERY(service_name)
\treturn waitfor(service_name)
end""",
        ),
        (
            """\tlocal function waitfor_remote(cmd, name, ...)
\t\tlocal global_name = "@" .. name
\t\tlocal local_name
\t\tif name == "snaxd" then
\t\t\tlocal_name = global_name .. "." .. (...)
\t\telse
\t\t\tlocal_name = global_name
\t\tend
\t\treturn waitfor(local_name, skynet.call, "SERVICE", "lua", cmd, global_name, ...)
\tend""",
            """\tlocal function waitfor_remote(cmd, name, ...)
\t\tlocal global_name = "@" .. name
\t\treturn waitfor(global_name, skynet.call, "SERVICE", "lua", cmd, global_name, ...)
\tend""",
        ),
    ],
    "lualib/skynet/datasheet/builder.lua": [
        (
            """local function releasehandle(source, handle)""",
            """local function acquirehandle(source, handle)
\tlocal c = customers[source]
\tif not c[handle] then
\t\tc[handle] = true
\t\tlocal h = handles[handle]
\t\th.ref = h.ref + 1
\tend
end

local function releasehandle(source, handle)""",
        ),
        (
            """\telse
\t\t-- report update to customers
\t\thandles[handle] = { ref = handles[t.handle].ref, name = name }
\t\tt.handle = handle""",
            """\telse
\t\t-- report update to customers
\t\thandles[handle] = { ref = 1, name = name }
\t\tt.handle = handle""",
        ),
        (
            """-- from customers
function datasheet.query(source, name)
\tlocal t = assert(dataset[name], "create data first")
\tlocal handle = t.handle
\tlocal h = handles[handle]
\th.ref = h.ref + 1
\tcustomers[source][handle] = true
\tskynet.ret(skynet.pack(handle))
end

-- from customers, monitor handle change
function datasheet.monitor(source, handle)
\tlocal h = assert(handles[handle], "Invalid data handle")
\tlocal t = dataset[h.name]
\tif t.handle ~= handle then\t-- already changes
\t\tcustomers[source][t.handle] = true
\t\tskynet.ret(skynet.pack(t.handle))
\telse
\t\tassert(not t.monitor[source])
\t\tlocal resp = skynet.response()
\t\tt.monitor[source]= function(ok, handle)
\t\t\tif ok then
\t\t\t\tcustomers[source][handle] = true
\t\t\tend
\t\t\tresp(ok, handle)
\t\tend
\tend
end""",
            """-- from customers
function datasheet.query(source, name)
\tlocal t = assert(dataset[name], "create data first")
\tlocal handle = t.handle
\tif skynet.ret(skynet.pack(handle)) then
\t\tacquirehandle(source, handle)
\tend
end

-- from customers, monitor handle change
function datasheet.monitor(source, handle)
\tlocal h = assert(handles[handle], "Invalid data handle")
\tlocal t = dataset[h.name]
\tif t.handle ~= handle then\t-- already changes
\t\tif skynet.ret(skynet.pack(t.handle)) then
\t\t\tacquirehandle(source, t.handle)
\t\tend
\telse
\t\tassert(not t.monitor[source])
\t\tlocal resp = skynet.response()
\t\tt.monitor[source]= function(ok, handle)
\t\t\tif ok then
\t\t\t\tif resp(true, handle) then
\t\t\t\t\tacquirehandle(source, handle)
\t\t\t\tend
\t\t\telse
\t\t\t\tresp(ok, handle)
\t\t\tend
\t\tend
\tend
end""",
        ),
    ],
    "lualib/skynet/cluster.lua": [
        (
            """function cluster.snax(node, name, address)
\tlocal snax = require "spacenet.snax"
\tif not address then
\t\taddress = cluster.call(node, ".service", "QUERY", "snaxd" , name)
\tend
\tlocal handle = skynet.call(clusterd, "lua", "proxy", node, address)
\treturn snax.bind(handle, name)
end

""",
            "",
        ),
    ],
    "service/bootstrap.lua": [
        ('local service = require "spacenet.service"\n', ""),
        (
            """\tlocal enablessl = skynet.getenv "enablessl"
\tif enablessl == "true" then
\t\tservice.new("ltls_holder", function ()
\t\t\tlocal c = require "ltls.init.c"
\t\t\tc.constructor()
\t\tend)
\tend

""",
            "",
        ),
    ],
    "service/clusterproxy.lua": [
        ("\t[skynet.PTYPE_SNAX] = skynet.PTYPE_SYSTEM,\n", ""),
    ],
}


def map_rel_path(rel: str) -> str:
    if rel == "lualib/skynet.lua":
        return "lualib/spacenet.lua"
    if rel.startswith("lualib/skynet/"):
        return "lualib/spacenet/" + rel[len("lualib/skynet/") :]
    return rel


def transform_lua(rel: str, data: bytes) -> bytes:
    text = data.decode("utf-8")
    transformed = REQUIRE_RE.sub(r"\1\2spacenet\3\2", text)
    for old, new in PATCHES.get(rel, ()):
        if old not in transformed:
            raise ValueError(f"patch target not found in {rel}: {old!r}")
        transformed = transformed.replace(old, new, 1)
    return transformed.encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def prune_empty_dirs(root: Path) -> None:
    for d in sorted(root.rglob("*"), key=lambda p: len(p.parts), reverse=True):
        if d.is_dir():
            try:
                d.rmdir()
            except OSError:
                pass


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify embedded Lua files match transformed third_party/skynet sources",
    )
    args = parser.parse_args()

    if not SKYNET.exists():
        print(f"ERROR: upstream skynet submodule missing at {SKYNET}", file=sys.stderr)
        return 1

    manifest_files = {rel for files in MANIFEST.values() for rel in files}
    unknown_patches = sorted(set(PATCHES) - manifest_files)
    if unknown_patches:
        print(f"ERROR: PATCHES references file(s) not in MANIFEST: {unknown_patches}", file=sys.stderr)
        return 1

    mismatches = 0
    total = 0
    for target_rel, files in MANIFEST.items():
        target_root = ROOT / target_rel
        expected: set[Path] = set()
        for rel in files:
            total += 1
            src = SKYNET / rel
            dst = target_root / map_rel_path(rel)
            expected.add(dst)
            if not src.exists():
                print(f"MISSING UPSTREAM: {src}", file=sys.stderr)
                mismatches += 1
                continue
            want_bytes = transform_lua(rel, src.read_bytes())
            if args.check:
                if not dst.exists():
                    print(f"MISSING EMBED: {dst}", file=sys.stderr)
                    mismatches += 1
                elif sha256_bytes(dst.read_bytes()) != sha256_bytes(want_bytes):
                    print(f"DRIFT: {dst} != transformed {src}", file=sys.stderr)
                    mismatches += 1
            else:
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.write_bytes(want_bytes)

        if target_root.exists():
            for existing in sorted(target_root.rglob("*.lua")):
                if existing not in expected:
                    if args.check:
                        print(f"UNEXPECTED EMBED: {existing}", file=sys.stderr)
                        mismatches += 1
                    else:
                        existing.unlink()
            if not args.check:
                prune_empty_dirs(target_root)

    if args.check:
        if mismatches:
            print(f"FAIL: {mismatches} issue(s) across {total} embedded Lua files", file=sys.stderr)
            return 1
        print(f"OK: all {total} embedded Lua files match transformed third_party/skynet")
    else:
        print(f"Synced {total} Lua files across {len(MANIFEST)} core/contrib packages")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
