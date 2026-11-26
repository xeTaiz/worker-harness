/**
 * Login-node helper programs. Each is Python 3.9 compatible, receives data only
 * through stdin/argv, and prints one JSON document.
 */
import type { ClusterProfile } from "./profiles.ts";
import { py, SlurmClientError, type SlurmTransport } from "./ssh.ts";

/** Run a helper after the profile's trusted runtime prelude (puts Slurm/apptainer on PATH). */
export function withPrelude(profile: Pick<ClusterProfile, "runtime_setup">, command: string): string {
  return `set -e\n${profile.runtime_setup ? profile.runtime_setup + "\n" : ""}${command}`;
}

export async function runJson<T>(transport: SlurmTransport, profile: ClusterProfile, source: string, input: unknown, options: { timeout_ms?: number; max_bytes?: number; signal?: AbortSignal; args?: string[] } = {}): Promise<T> {
  const output = await transport(profile, withPrelude(profile, py(source, options.args)), JSON.stringify(input), { timeout_ms: options.timeout_ms, max_bytes: options.max_bytes, signal: options.signal });
  try {
    return JSON.parse(output) as T;
  } catch {
    throw new SlurmClientError("REMOTE_OUTPUT_INVALID", "login-node helper did not print JSON", output.slice(-1024));
  }
}

/**
 * Resolve and create the caller's private lease parent
 * `<root>/.wh-leases/<cluster username, else uid>/` (0700, owned by the caller).
 * The shared `<root>/.wh-leases` is never chmodded unless this call creates it,
 * in which case it becomes sticky and world-writable (like /tmp) so other cluster
 * accounts on the same share can add their own private child.
 */
export const LEASE_PARENT = String.raw`
# wh:lease-parent
import json,os,pwd,re,stat,sys
p=json.load(sys.stdin); os.umask(0o077)
root=p['root']
if not os.path.isdir(root): raise SystemExit('storage root is not a directory: '+root)
uid=os.getuid()
try: name=pwd.getpwuid(uid).pw_name
except KeyError: name=''
if not re.match(r'^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$',name or ''): name=str(uid)
base=os.path.join(root,'.wh-leases'); mine=os.path.join(base,name)
if os.path.islink(base): raise SystemExit('symlink in run path forbidden: '+base)
if not os.path.isdir(base):
 try:
  os.mkdir(base,0o700); os.chmod(base,0o1777)
 except FileExistsError: pass
if os.path.islink(mine): raise SystemExit('symlink in run path forbidden: '+mine)
if not os.path.isdir(mine): os.mkdir(mine,0o700)
st=os.lstat(mine)
if st.st_uid!=uid: raise SystemExit('lease directory is owned by another account: '+mine)
if stat.S_IMODE(st.st_mode)!=0o700: os.chmod(mine,0o700)
print(json.dumps({'parent':mine}))
`;

/**
 * Create `<parent>/<lease_id>/` (0700) under the caller-owned parent from
 * `LEASE_PARENT` and write the run files. Existing
 * identical files are kept; differing files are a conflict, except names listed in
 * `replaceable` (the authkey), which are replaced atomically only while no
 * submission has started.
 */
export const STAGE = String.raw`
# wh:stage
import json,os,sys
p=json.load(sys.stdin); os.umask(0o077)
parent=p['parent']; run=os.path.join(parent,p['lease_id'])
if os.path.islink(parent) or not os.path.isdir(parent) or os.lstat(parent).st_uid!=os.getuid(): raise SystemExit('lease parent is not a private directory of this account: '+parent)
if os.path.islink(run): raise SystemExit('symlink in run path forbidden: '+run)
if not os.path.isdir(run): os.mkdir(run,0o700)
os.chmod(run,0o700)
started=os.path.lexists(os.path.join(run,'submission-started'))
def write(dest,content):
 tmp=dest+'.tmp-wh'
 if os.path.lexists(tmp): os.unlink(tmp)
 fd=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
 with os.fdopen(fd,'w') as f: f.write(content); f.flush(); os.fsync(f.fileno())
 os.replace(tmp,dest)
for name,content in sorted(p['files'].items()):
 if '/' in name or name in ('.','..'): raise SystemExit('invalid file name: '+name)
 dest=os.path.join(run,name)
 if os.path.islink(dest): raise SystemExit('symlink run file forbidden: '+name)
 if os.path.exists(dest):
  with open(dest) as f: same=f.read()==content
  if same: continue
  if name not in p['replaceable'] or started: raise SystemExit('staged file conflict: '+name)
 write(dest,content)
rt=os.path.join(run,'runtime')
if not os.path.isdir(rt): os.mkdir(rt,0o700)
print(json.dumps({'run_dir':run}))
`;

/**
 * Fenced, at-most-once sbatch. A durable `submission-started` marker precedes the
 * call; `submitted.json` is the receipt. A marker without receipt means the outcome
 * is unknown and sbatch is never retried.
 */
export const SUBMIT = String.raw`
# wh:submit
import fcntl,json,os,subprocess,sys,tempfile
p=json.load(sys.stdin); run=p['run']; os.umask(0o077)
with open(os.path.join(run,'submit.lock'),'a') as lock:
 fcntl.flock(lock,fcntl.LOCK_EX)
 receipt=os.path.join(run,'submitted.json'); marker=os.path.join(run,'submission-started')
 if os.path.exists(receipt):
  with open(receipt) as f: print(f.read()); sys.exit(0)
 if os.path.lexists(marker):
  print(json.dumps({'uncertain':True})); sys.exit(0)
 fd=os.open(marker,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600); os.fsync(fd); os.close(fd)
 dfd=os.open(run,os.O_RDONLY); os.fsync(dfd); os.close(dfd)
 try:
  r=subprocess.run(['sbatch']+p['args'],stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=90)
 except subprocess.TimeoutExpired:
  print(json.dumps({'uncertain':True})); sys.exit(0)
 result={'exit_code':r.returncode,'stdout':r.stdout[-4096:],'stderr':r.stderr[-4096:]}
 if r.returncode==0:
  first=r.stdout.strip().split(';')[0]
  if first.isdigit(): result['scheduler_job_id']=first
 fd,tmp=tempfile.mkstemp(prefix='.submitted.',dir=run)
 with os.fdopen(fd,'w') as f: json.dump(result,f); f.flush(); os.fsync(f.fileno())
 os.replace(tmp,receipt); print(json.dumps(result))
`;

/** Read a prior receipt without ever invoking sbatch. */
export const READ_RECEIPT = String.raw`
# wh:read-receipt
import json,os,sys
run=json.load(sys.stdin)['run']
receipt=os.path.join(run,'submitted.json')
if os.path.exists(receipt):
 with open(receipt) as f: print(f.read())
else: print(json.dumps({'started':os.path.lexists(os.path.join(run,'submission-started'))}))
`;

/** Current (squeue) and historical (sacct) rows for our allocations, by id or by job name. */
export const SCHEDULER_ROWS = String.raw`
# wh:scheduler-rows
import getpass,json,subprocess,sys
p=json.load(sys.stdin); user=getpass.getuser()
def run(args):
 r=subprocess.run(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=30)
 if r.returncode: raise SystemExit(r.stderr[-4096:])
 return r.stdout
rows=[]
for line in run(['squeue','--noheader','--user='+user,'--name='+','.join(p['names']),'--format=%i|%100j|%100k|%T|%R']).splitlines():
 v=line.split('|',4)
 if len(v)==5: rows.append(dict(zip(['id','name','comment','state','reason'],[s.strip() for s in v]),source='squeue'))
for line in run(['sacct','--noheader','--parsable2','-X','--user='+user,'--starttime='+p['since'],'--name='+','.join(p['names']),'--format=JobIDRaw,JobName%100,Comment%100,State%40,Reason%200']).splitlines():
 v=line.split('|')
 if len(v)>=5: rows.append(dict(zip(['id','name','comment','state','reason'],[s.strip() for s in v[:5]]),source='sacct'))
print(json.dumps(rows))
`;

/** Partition inventory for resource sizing (read-only). */
export const INVENTORY = String.raw`
# wh:inventory
import json,subprocess,sys
def run(args):
 r=subprocess.run(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,universal_newlines=True,timeout=25)
 if r.returncode: raise SystemExit(r.stderr[-4096:])
 return r.stdout[:1048576]
part=sys.argv[1]
print(json.dumps(dict(sinfo=run(['sinfo','--Node','--noheader','--partition='+part,'--format=NodeName=%N Partition=%P State=%T']),nodes=run(['scontrol','--oneliner','show','nodes']),partition=run(['scontrol','--oneliner','show','partition',part]))))
`;

export interface SchedulerRow { id: string; name: string; comment: string; state: string; reason: string; source: "squeue" | "sacct" }
export interface SubmitReceipt { exit_code?: number; stdout?: string; stderr?: string; scheduler_job_id?: string; uncertain?: boolean; started?: boolean }
