import asyncio, importlib.util, logging, os, socket, subprocess, sys, threading, time
comp, srv, N = sys.argv[1], sys.argv[2], int(sys.argv[3])
spec = importlib.util.spec_from_file_location("ap_under_test", comp); mod = importlib.util.module_from_spec(spec); sys.modules["ap_under_test"] = mod; spec.loader.exec_module(mod)
s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
p = subprocess.Popen([sys.executable, srv, "http", str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
for _ in range(150):
    try: socket.create_connection(("127.0.0.1", port), 0.5).close(); break
    except OSError: time.sleep(0.2)
os.environ["MINI_T"] = "Bearer t0k"
LOG = logging.getLogger("x")
cfg = {"name": "web", "type": "http", "url": f"http://127.0.0.1:{port}/mcp", "headers_env": {"Authorization": "MINI_T"}}
call = lambda i: asyncio.run(mod._call_mcp_tool_async(log=LOG, server_cfg=cfg, tool_name="echo", tool_args={"text": f"v{i}"}, parse_as="auto"))
print("warm", call(-1)["value"])
errs, ok = [], []
def worker(i):
    try: ok.append(call(i)["value"])
    except BaseException as e: errs.append(repr(e)[:150])
t0 = time.time(); ts = [threading.Thread(target=worker, args=(i,)) for i in range(N)]
[t.start() for t in ts]; [t.join(200) for t in ts]
print(f"N={N} ok={len(ok)} errs={len(errs)} {time.time()-t0:.1f}s", errs[:2]); p.kill()
