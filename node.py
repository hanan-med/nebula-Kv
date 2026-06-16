from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from kafka import KafkaProducer
import hashlib, os, time, json, httpx, redis, glob, threading, random

app = FastAPI(title="Nebula-KV Node")

NODE_ID  = os.environ.get("NODE_ID")
PEERS    = os.environ.get("PEERS").split(",")
REPLICATION_FACTOR = 3
QUORUM   = 2

# ─────────────────────────────────────────────
# (Objectif 1) LSM-Tree  —  WAL + Memtable + SSTable SUR DISQUE
# ─────────────────────────────────────────────
DATA_DIR = f"/data/{NODE_ID}"
os.makedirs(DATA_DIR, exist_ok=True)

memtable: dict = {}
sstable:  dict = {}   # vue en mémoire des SSTables sur disque
wal:      list = []
FLUSH_THRESHOLD = 5

def _load_sstables_from_disk():
    """Au démarrage, recharge tous les SSTables persistés."""
    for path in sorted(glob.glob(f"{DATA_DIR}/sstable_*.json")):
        with open(path) as f:
            sstable.update(json.load(f))
    print(f"[{NODE_ID}] SSTables rechargés depuis le disque : {len(sstable)} clés")

_load_sstables_from_disk()

def flush_if_needed():
    """Flush memtable → SSTable JSON sur disque quand seuil atteint."""
    if len(memtable) >= FLUSH_THRESHOLD:
        sstable.update(memtable)
        ts = int(time.time() * 1000)
        path = f"{DATA_DIR}/sstable_{ts}.json"
        with open(path, "w") as f:
            json.dump(dict(memtable), f)
        memtable.clear()
        print(f"[{NODE_ID}] Flush → {path}  ({len(sstable)} clés totales sur disque)")

# ─────────────────────────────────────────────
# Redis  —  Cache lecture (TTL 60 s)
# ─────────────────────────────────────────────
try:
    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    r.ping()
    REDIS_OK = True
except Exception:
    REDIS_OK = False

REDIS_TTL = 60   # secondes

def cache_get(key: str):
    if not REDIS_OK:
        return None
    try:
        return r.get(f"kv:{key}")
    except Exception:
        return None

def cache_set(key: str, value: str):
    if not REDIS_OK:
        return
    try:
        r.setex(f"kv:{key}", REDIS_TTL, value)
    except Exception:
        pass

def cache_delete(key: str):
    if not REDIS_OK:
        return
    try:
        r.delete(f"kv:{key}")
    except Exception:
        pass

# ─────────────────────────────────────────────
# (Objectif 5) Kafka Producer — CDC
# ─────────────────────────────────────────────
kafka_producer = None

def get_kafka_producer():
    global kafka_producer
    if kafka_producer is None:
        try:
            kafka_producer = KafkaProducer(
                bootstrap_servers=["kafka:9092"],
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=3,
            )
        except Exception as e:
            print(f"Kafka connection error: {e}")
    return kafka_producer

# ─────────────────────────────────────────────
# (Objectif 2) Consistent Hashing + VNodes
# ─────────────────────────────────────────────
VNODES_PER_NODE = 3
ring: dict = {}
for node in PEERS:
    for v in range(VNODES_PER_NODE):
        h = hashlib.md5(f"{node}-{v}".encode()).hexdigest()
        ring[h] = node
sorted_ring = sorted(ring.keys())

def get_responsible_nodes(key: str, count: int = REPLICATION_FACTOR):
    h = hashlib.md5(key.encode()).hexdigest()
    nodes = []
    for rp in sorted_ring:
        if rp >= h:
            c = ring[rp]
            if c not in nodes:
                nodes.append(c)
        if len(nodes) == count:
            break
    for rp in sorted_ring:
        if len(nodes) == count:
            break
        c = ring[rp]
        if c not in nodes:
            nodes.append(c)
    return nodes

# ─────────────────────────────────────────────
# Raft simplifié  —  Leader Election
# ─────────────────────────────────────────────
raft_state = {
    "role":        "follower",   # follower | candidate | leader
    "term":        0,
    "voted_for":   None,
    "leader":      None,
    "last_heartbeat": time.time(),
}
raft_lock = threading.Lock()

ELECTION_TIMEOUT_MIN = 3.0   # secondes
ELECTION_TIMEOUT_MAX = 6.0
HEARTBEAT_INTERVAL   = 1.5

class RaftVoteRequest(BaseModel):
    term: int
    candidate_id: str

class RaftVoteResponse(BaseModel):
    term: int
    vote_granted: bool

@app.post("/raft/vote", response_model=RaftVoteResponse)
def raft_request_vote(req: RaftVoteRequest):
    """Un candidat demande le vote de ce nœud."""
    with raft_lock:
        # Si le terme du candidat est plus récent, on revient follower
        if req.term > raft_state["term"]:
            raft_state["term"]      = req.term
            raft_state["role"]      = "follower"
            raft_state["voted_for"] = None

        grant = False
        if (req.term == raft_state["term"]
                and raft_state["voted_for"] in (None, req.candidate_id)):
            raft_state["voted_for"] = req.candidate_id
            raft_state["last_heartbeat"] = time.time()
            grant = True

        return RaftVoteResponse(term=raft_state["term"], vote_granted=grant)

@app.post("/raft/heartbeat")
def raft_heartbeat(payload: dict):
    """Le leader envoie son heartbeat périodique."""
    with raft_lock:
        term   = payload.get("term", 0)
        leader = payload.get("leader_id", "")
        if term >= raft_state["term"]:
            raft_state["term"]            = term
            raft_state["role"]            = "follower"
            raft_state["leader"]          = leader
            raft_state["last_heartbeat"]  = time.time()
    return {"status": "ok"}

@app.get("/raft/status")
def raft_status():
    return {
        "node":   NODE_ID,
        "role":   raft_state["role"],
        "term":   raft_state["term"],
        "leader": raft_state["leader"],
    }

def _start_election():
    """Lance une élection : passe candidate et demande les votes."""
    with raft_lock:
        raft_state["role"]      = "candidate"
        raft_state["term"]     += 1
        raft_state["voted_for"] = NODE_ID
        raft_state["leader"]    = None
        current_term = raft_state["term"]

    votes = 1   # vote pour soi-même
    peers_only = [p for p in PEERS if p != NODE_ID]

    for peer in peers_only:
        try:
            resp = httpx.post(
                f"http://{peer}:8000/raft/vote",
                json={"term": current_term, "candidate_id": NODE_ID},
                timeout=1.5,
            )
            if resp.status_code == 200 and resp.json().get("vote_granted"):
                votes += 1
        except Exception:
            pass

    with raft_lock:
        # Vérifier que le terme n'a pas changé pendant l'élection
        if raft_state["term"] == current_term and raft_state["role"] == "candidate":
            if votes > len(PEERS) / 2:
                raft_state["role"]   = "leader"
                raft_state["leader"] = NODE_ID
                print(f"[{NODE_ID}] ✅ Élu LEADER (terme {current_term}, votes {votes}/{len(PEERS)})")
            else:
                raft_state["role"] = "follower"
                print(f"[{NODE_ID}] Élection échouée ({votes} votes)")

def _send_heartbeats():
    """Le leader envoie des heartbeats à tous les followers."""
    peers_only = [p for p in PEERS if p != NODE_ID]
    for peer in peers_only:
        try:
            httpx.post(
                f"http://{peer}:8000/raft/heartbeat",
                json={"term": raft_state["term"], "leader_id": NODE_ID},
                timeout=1.0,
            )
        except Exception:
            pass

def _raft_loop():
    """Thread Raft : timeout → élection, ou heartbeat si leader."""
    time.sleep(random.uniform(2, 5))   # délai initial aléatoire
    while True:
        with raft_lock:
            role = raft_state["role"]
            last_hb = raft_state["last_heartbeat"]

        if role == "leader":
            _send_heartbeats()
            time.sleep(HEARTBEAT_INTERVAL)
        else:
            timeout = random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)
            if time.time() - last_hb > timeout:
                print(f"[{NODE_ID}] ⏱ Timeout élection — lancement campagne")
                _start_election()
            time.sleep(0.5)

threading.Thread(target=_raft_loop, daemon=True).start()

# ─────────────────────────────────────────────
# Modèles
# ─────────────────────────────────────────────
class KVRequest(BaseModel):
    key: str
    value: str

# ─────────────────────────────────────────────
# Endpoints internes (réplication)
# ─────────────────────────────────────────────
@app.post("/internal/write")
def internal_write(req: KVRequest):
    wal.append({"key": req.key, "value": req.value, "ts": time.time()})
    memtable[req.key] = req.value
    flush_if_needed()
    cache_set(req.key, req.value)   # mise à jour cache Redis
    return {"status": "ok", "node": NODE_ID}

@app.get("/internal/read/{key}")
def internal_read(key: str):
    if key in memtable:
        return {"value": memtable[key], "source": "memtable"}
    if key in sstable:
        return {"value": sstable[key], "source": "sstable_disk"}
    raise HTTPException(404, "not found")

# ─────────────────────────────────────────────
# SET — Quorum + CDC Kafka
# ─────────────────────────────────────────────
@app.post("/set")
def set_key(req: KVRequest):
    responsible_nodes = get_responsible_nodes(req.key)
    acks, failed_nodes = 0, []

    for node in responsible_nodes:
        if node == NODE_ID:
            internal_write(req)
            acks += 1
        else:
            try:
                resp = httpx.post(
                    f"http://{node}:8000/internal/write",
                    json=req.dict(), timeout=2,
                )
                if resp.status_code == 200:
                    acks += 1
            except Exception:
                failed_nodes.append(node)
                # (A+) Hinted Handoff
                memtable[f"__hint__{node}__{req.key}"] = req.value

    if acks < QUORUM:
        raise HTTPException(500, f"Quorum failed: {acks}/{REPLICATION_FACTOR}")

    # Invalider le cache Redis (la nouvelle valeur sera rechargée à la prochaine lecture)
    cache_delete(req.key)

    # CDC → Kafka
    event = {
        "event": "SET",
        "key":   req.key,
        "value": req.value,
        "node":  NODE_ID,
        "timestamp": time.time(),
        "acks":  acks,
        "responsible_nodes": responsible_nodes,
    }
    kafka_status = "Kafka unavailable"
    try:
        producer = get_kafka_producer()
        if producer:
            producer.send("kv-changes", value=event)
            producer.flush()
            kafka_status = "sent to Kafka ✅"
    except Exception as e:
        kafka_status = f"Kafka error: {e}"

    return {
        "status": "SUCCESS",
        "responsible_nodes": responsible_nodes,
        "acks": acks,
        "quorum_required": QUORUM,
        "failed_nodes": failed_nodes,
        "cdc_kafka": kafka_status,
        "raft_leader": raft_state["leader"],
    }

# ─────────────────────────────────────────────
# GET — Redis cache → memtable → sstable → répliques
# ─────────────────────────────────────────────
@app.get("/get/{key}")
def get_key(key: str):
    # 1. Cache Redis (lecture rapide)
    cached = cache_get(key)
    if cached is not None:
        return {"value": cached, "source": "redis_cache"}

    # 2. Données locales
    responsible_nodes = get_responsible_nodes(key)
    for node in responsible_nodes:
        try:
            if node == NODE_ID:
                result = internal_read(key)
                cache_set(key, result["value"])   # remplir le cache
                return result
            resp = httpx.get(
                f"http://{node}:8000/internal/read/{key}", timeout=2
            )
            if resp.status_code == 200:
                data = resp.json()
                cache_set(key, data["value"])
                return data
        except Exception:
            continue

    raise HTTPException(404, "key not found on any replica")

# ─────────────────────────────────────────────
# DELETE
# ─────────────────────────────────────────────
@app.delete("/delete/{key}")
def delete_key(key: str):
    memtable.pop(key, None)
    sstable.pop(key, None)
    cache_delete(key)
    return {"status": "deleted", "key": key, "node": NODE_ID}

# ─────────────────────────────────────────────
# HEALTH
# ─────────────────────────────────────────────
@app.get("/health")
def health():
    sstable_files = len(glob.glob(f"{DATA_DIR}/sstable_*.json"))
    return {
        "node":           NODE_ID,
        "raft_role":      raft_state["role"],
        "raft_leader":    raft_state["leader"],
        "raft_term":      raft_state["term"],
        "memtable_size":  len(memtable),
        "sstable_keys":   len(sstable),
        "sstable_files":  sstable_files,
        "wal_entries":    len(wal),
        "redis_cache":    "connected" if REDIS_OK else "disconnected",
        "kafka":          "connected" if get_kafka_producer() else "disconnected",
        "ring_preview":   get_responsible_nodes("test-key"),
    }
