# Read the scheduler, its inputs and archive metadata without importing product code.
from __future__ import print_function
import ast, hashlib, json, os, re, sys, time

shared, expected_hash, key_hash = sys.argv[1:]
# Name the item that could not be confirmed. Only this word leaves the container.
def stop(problem):
    print(json.dumps(dict(problem=problem)))
    sys.exit(0)
with open(shared) as f:
    cfg = json.load(f)
    file_time = os.fstat(f.fileno()).st_mtime
def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()
if digest(cfg["mysql"]["password"]) != expected_hash or digest(cfg["base"]["pbeconfig"]) != key_hash:
    stop("credential")

pids = []
with open("/proc/stat") as f:
    boot = next(int(l.split()[1]) for l in f if l.startswith("btime "))
for pid in os.listdir("/proc"):
    if not pid.isdigit(): continue
    try:
        with open("/proc/"+pid+"/cmdline","rb") as f: args = f.read().split(b"\0")
        if not os.path.basename(args[0]).startswith(b"python"): continue
        path = next((v for v in args[1:] if os.path.basename(v)==b"schedule.py"), None)
        if path is None: continue
        with open("/proc/"+pid+"/stat") as f: ticks = int(f.read().rsplit(")",1)[1].split()[19])
        cwd = os.readlink("/proc/"+pid+"/cwd")
        pids.append((pid,os.path.join(cwd,path.decode()),boot+float(ticks)/os.sysconf("SC_CLK_TCK")))
    except (IOError,OSError): continue
if len(pids)!=1: stop("scheduler")
pid, script, started = pids[0]
with open("/proc/"+pid+"/environ","rb") as f:
    env=dict(k.split("=",1) for k in f.read().decode().split("\0") if "=" in k)
def enabled(name):
    return env.get(name,"true") == "true"

backup, clean = enabled("DBBACKUP_ENBALE"), enabled("DBCLEAN_ENBALE")
def tree(path):
    with open(path,"rb") as f: return ast.parse(f.read(),path)
def callname(call):
    return getattr(call.func,"id",getattr(call.func,"attr",""))
def strings(node):
    return [n.s for n in ast.walk(node) if isinstance(n,ast.Str)]
schema=""
# load_db_config() uses the shared copy only for this Kubernetes image and launch environment.
if "KUBERNETES_SERVICE_HOST" not in env or not os.path.exists("/usr/bin/mysqldump-ob"): stop("image")
if clean:
    sched=tree(script)
    funcs=[n for n in ast.walk(sched) if isinstance(n,ast.FunctionDef) and n.name=="db_clean_job"]
    calls=[n for f in funcs for n in ast.walk(f) if isinstance(n,ast.Call) and callname(n)=="clean_agent_monitor_db"]
    if len(calls)!=1 or not any(isinstance(n,ast.Name) and n.id=="db_config" for n in ast.walk(calls[0])): stop("cleanup")
    # The deployed scheduler caches load_db_config() in db_config at startup.
    if not any(isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="db_config" for t in n.targets)
               and isinstance(n.value,ast.Call) and callname(n.value)=="load_db_config" for n in ast.walk(sched)): stop("cleanup")
    module=tree(os.path.join(os.path.dirname(script),"db_backup.py"))
    funcs=[n for n in ast.walk(module) if isinstance(n,ast.FunctionDef) and n.name=="clean_agent_monitor_db"]
    if len(funcs)!=1: stop("cleanup")
    names=set()
    for s in strings(funcs[0]):
        names.update(re.findall(r"(?:^|\s)(?:-D\s*|--database(?:=|\s+))['\"\x60]?([A-Za-z_][A-Za-z0-9_]*)",s))
        if s=="agent_monitor_db": names.add(s)
    if len(names)!=1: stop("cleanup")
    schema=names.pop()

latest, archive_name=0,""
if backup:
    root=env.get("ARCHIVE_DIR", "/data/titan-backup")
    if not os.path.isabs(root) or not os.path.isdir(root): stop("archive")
    def fail(err): raise err
    for loc,ds,fs in os.walk(root,onerror=fail):
        for filename in fs:
            if not re.match(r"^mysql-backup-.+\.tar\.gz$",filename): continue
            p=os.path.join(loc,filename)
            if not os.path.islink(p) and os.path.isfile(p) and os.path.getsize(p)>0:
                stamp=os.path.getmtime(p)
                if stamp>latest: latest,archive_name=stamp,filename
print(json.dumps(dict(started=started,fileTime=file_time,now=time.time(),archive=latest,archiveName=archive_name,backup=backup,clean=clean,schema=schema)))
