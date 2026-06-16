import httpx, time

N = 100
latencies_write, latencies_read = [], []

for i in range(N):
    start = time.time()
    httpx.post("http://localhost:8001/set", json={"key": f"k{i}", "value": f"v{i}"})
    latencies_write.append((time.time()-start)*1000)

for i in range(N):
    start = time.time()
    httpx.get(f"http://localhost:8002/get/k{i}")
    latencies_read.append((time.time()-start)*1000)

avg_w = sum(latencies_write)/N
avg_r = sum(latencies_read)/N

print(f"Write avg: {avg_w:.2f} ms")
print(f"Read avg: {avg_r:.2f} ms")
print(f"Write throughput: {N/(sum(latencies_write)/1000):.2f} ops/sec")
print(f"Read throughput: {N/(sum(latencies_read)/1000):.2f} ops/sec")