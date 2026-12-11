import asyncio, socket, subprocess, sys, threading, time
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client
srv = sys.argv[1]; N = int(sys.argv[2])
s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
p = subprocess.Popen([sys.executable, srv, "http", str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
for _ in range(150):
    try: socket.create_connection(("127.0.0.1", port), 0.5).close(); break
    except OSError: time.sleep(0.2)
async def one(i):
    async with streamablehttp_client(f"http://127.0.0.1:{port}/mcp", headers={"Authorization": "Bearer t0k"}) as (r, w, _):
        async with ClientSession(r, w) as ss:
            await asyncio.wait_for(ss.initialize(), 60)
            return (await ss.call_tool("echo", {"text": f"v{i}"})).content[0].text
errs, ok = [], []
def worker(i):
    try: ok.append(asyncio.run(one(i)))
    except BaseException as e: errs.append(repr(e)[:120])
t0 = time.time(); ts = [threading.Thread(target=worker, args=(i,)) for i in range(N)]
[t.start() for t in ts]; [t.join(150) for t in ts]
print(f"N={N} ok={len(ok)} errs={len(errs)} {time.time()-t0:.1f}s", errs[:2]); p.kill()
