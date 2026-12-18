"""DayMesh·帝江 — 算力串联 core (百版推进, rounds 1-100).

Establishes the first unified codebase for the compute-pool line
(previously scattered pipeline scripts / SMB pool / RPC splits).
Pure scheduler/accounting logic: nodes, jobs, assignment, transfer,
pipeline, model-split, fan/thermal sync, honest utilization accounting
(capacity is not use — idle must be reported as idle), resilience, CLI.
No node is contacted by this module; live runs stay on the real machines.
"""
import hashlib, json, math, re

VERSION = "2.0.0"
CATALOG = []
def _r(n):
    def deco(fn): CATALOG.append((n, fn.__name__)); return fn
    return deco
def _clamp(v, lo, hi): return max(lo, min(hi, v))

# --- 1-10 nodes ---
@_r(1)
def valid_node(n):
    return isinstance(n, dict) and bool(n.get("name")) and n.get("cores", 0) > 0
@_r(2)
def node_capabilities(n):
    return [k for k in ("cpu", "gpu", "ane") if n.get(k)]
@_r(3)
def node_score(n):
    return round(n.get("cores", 0) * 10 + n.get("gpu_gflops", 0) / 10
                 + n.get("mem_gb", 0) * 2 + (50 if n.get("ane") else 0), 1)
@_r(4)
def node_capacity(n): return {"cores": n.get("cores", 0), "mem_gb": n.get("mem_gb", 0),
                              "gpu": bool(n.get("gpu"))}
@_r(5)
def node_stale(last_ms, now_ms, limit=30000): return now_ms - last_ms > limit
@_r(6)
def load_classify(load1, cores):
    r = load1 / cores if cores else 99
    return "idle" if r < 0.1 else "busy" if r < 0.85 else "saturated"
@_r(7)
def resource_weights():
    return {"cpu": 1.0, "gpu": 3.0, "ane": 2.0, "mem_gb": 0.2}
@_r(8)
def rank_nodes(nodes):
    return sorted(nodes, key=node_score, reverse=True)
@_r(9)
def drain_decision(node, jobs_running):
    return "drain" if node.get("draining") and jobs_running == 0 else \
           "wait" if node.get("draining") else "serve"
@_r(10)
def node_join_state(known, name):
    return "known" if name in known else "new"

# --- 11-20 jobs ---
@_r(11)
def valid_job(j):
    return isinstance(j, dict) and bool(j.get("id")) and j.get("work", 0) > 0
@_r(12)
def job_estimate_seconds(work, node):
    rate = max(1.0, node_score(node))
    return round(work / rate, 2)
@_r(13)
def split_chunks(work, n):
    base, rem = divmod(work, n)
    return [base + (1 if i < rem else 0) for i in range(n)]
@_r(14)
def chunk_size_for(work, nodes):
    return max(1, math.ceil(work / max(1, len(nodes))))
@_r(15)
def priority_key(j): return (-j.get("priority", 0), j.get("deadline", 10 ** 18))
@_r(16)
def deadline_ok(est_seconds, deadline_in_seconds):
    return est_seconds <= deadline_in_seconds
@_r(17)
def affinity_ok(job, node):
    need = job.get("needs")
    return True if not need else bool(node.get(need))
@_r(18)
def gpu_needed(job): return job.get("needs") == "gpu"
@_r(19)
def mem_fits(job, node): return job.get("mem_gb", 0) <= node.get("mem_gb", 0)
@_r(20)
def queue_order(jobs): return sorted(jobs, key=priority_key)

# --- 21-30 scheduling ---
@_r(21)
def assign_greedy(chunks, nodes):
    """chunks: list of work sizes; returns [(chunk_idx, node_name)]."""
    ranked = rank_nodes([n for n in nodes if not n.get("draining")])
    if not ranked: return []
    load = {n["name"]: 0 for n in ranked}; out = []
    for i, w in sorted(enumerate(chunks), key=lambda t: -t[1]):
        name = min(load, key=lambda k: load[k] / max(1.0, node_score(
            next(n for n in ranked if n["name"] == k))))
        load[name] += w; out.append((i, name))
    return sorted(out)
@_r(22)
def balance_ratio(loads):
    vals = [v for v in loads.values() if v > 0]
    return round(max(vals) / min(vals), 3) if len(vals) > 1 else 1.0
@_r(23)
def steal_decision(my_queue, peer_queue):
    return "steal" if my_queue == 0 and peer_queue > 1 else "wait"
@_r(24)
def preempt_ok(running_priority, incoming_priority):
    return incoming_priority > running_priority + 10
@_r(25)
def retry_decision(attempts, max_attempts=3):
    return "retry" if attempts < max_attempts else "fail"
@_r(26)
def retry_backoff(attempt, base=2, cap=60): return min(cap, base * 2 ** attempt)
@_r(27)
def job_timeout(estimate, factor=3): return max(30, int(estimate * factor))
@_r(28)
def lease_valid(lease_until_ms, now_ms): return now_ms < lease_until_ms
@_r(29)
def job_heartbeat_due(last_ms, now_ms, interval=10000):
    return now_ms - last_ms >= interval
@_r(30)
def job_complete(done_chunks, total_chunks):
    return total_chunks > 0 and done_chunks >= total_chunks

# --- 31-40 transfer / pool ---
@_r(31)
def content_hash(data): return hashlib.sha256(data).hexdigest()
@_r(32)
def transfer_plan(size, chunk=64 * 1024 * 1024):
    n = math.ceil(size / chunk) if size else 0
    return [{"idx": i, "offset": i * chunk, "bytes": min(chunk, size - i * chunk)}
            for i in range(n)]
@_r(33)
def transfer_estimate_seconds(size, mib_per_s):
    return round(size / (mib_per_s * 1024 * 1024), 2) if mib_per_s else None
@_r(34)
def compression_ratio(orig, packed): return round(packed / orig, 4) if orig else 0.0
@_r(35)
def choose_compress(size, ratio, mib_per_s, cpu_seconds):
    saved = transfer_estimate_seconds(size, mib_per_s) * (1 - ratio)
    return saved > cpu_seconds
@_r(36)
def resume_offset(done_bytes, size): return min(done_bytes, size)
@_r(37)
def verify_transfer(expected_hash, data): return content_hash(data) == expected_hash
@_r(38)
def pool_path(pool_root, name):
    return pool_root.rstrip("/") + "/" + name.lstrip("/")
@_r(39)
def dedupe_artifacts(items):
    seen, out = set(), []
    for it in items:
        h = it.get("hash")
        if h in seen: continue
        seen.add(h); out.append(it)
    return out
@_r(40)
def cache_hit(artifact_hash, pool_hashes): return artifact_hash in pool_hashes

# --- 41-50 pipeline ---
@_r(41)
def topo_order(stages):
    """stages: {name: [deps]} -> dependency-first order, cycle -> []."""
    out, state = [], {}
    def visit(s):
        if state.get(s) == 2: return True
        if state.get(s) == 1: return False
        state[s] = 1
        for d in stages.get(s, []):
            if not visit(d): return False
        state[s] = 2; out.append(s); return True
    return out if all(visit(s) for s in stages) else []
@_r(42)
def critical_path_seconds(stages, durations):
    memo = {}
    def cp(s):
        if s not in memo:
            deps = stages.get(s, [])
            memo[s] = durations.get(s, 0) + max([cp(d) for d in deps], default=0)
        return memo[s]
    return max([cp(s) for s in stages], default=0)
@_r(43)
def parallel_width(stages):
    return max(1, len(stages) - len({d for deps in stages.values() for d in deps}))
@_r(44)
def stage_estimate(work, node): return job_estimate_seconds(work, node)
@_r(45)
def bottleneck(durations):
    return max(durations, key=durations.get) if durations else None
@_r(46)
def overlap_seconds(a_start, a_end, b_start, b_end):
    return max(0, min(a_end, b_end) - max(a_start, b_start))
@_r(47)
def fanout_plan(items, nodes):
    return [(it, nodes[i % len(nodes)]["name"]) for i, it in enumerate(items)] if nodes else []
@_r(48)
def fanin_ready(done, total): return total > 0 and done >= total
@_r(49)
def barrier_wait(done_nodes, all_nodes):
    return sorted(set(all_nodes) - set(done_nodes))
@_r(50)
def pipeline_health(stage_states):
    if any(s == "failed" for s in stage_states.values()): return "failed"
    if all(s == "done" for s in stage_states.values()): return "done"
    return "running"

# --- 51-60 model / RPC split ---
@_r(51)
def layers_split(total_layers, node_mem_gb_list, layer_gb):
    caps = [int(m / layer_gb) for m in node_mem_gb_list]
    if sum(caps) < total_layers: return None
    out, left = [], total_layers
    for c in caps:
        take = min(c, left); out.append(take); left -= take
    return out
@_r(52)
def ngl_estimate(mem_gb, layer_gb): return int(mem_gb / layer_gb) if layer_gb else 0
@_r(53)
def model_mem_gb(params_b, bits=4):
    return round(params_b * bits / 8 * 1.1, 2)
@_r(54)
def rpc_nodes_needed(model_gb, per_node_gb):
    return math.ceil(model_gb / per_node_gb) if per_node_gb else None
@_r(55)
def offload_decision(model_gb, local_gb):
    return "local" if model_gb <= local_gb else "split-rpc"
@_r(56)
def context_fits(ctx_tokens, kv_gb_per_1k, free_gb):
    return ctx_tokens / 1000 * kv_gb_per_1k <= free_gb
@_r(57)
def quant_bits(name):
    return {"q4": 4, "q5": 5, "q8": 8, "f16": 16}.get((name or "").lower())
@_r(58)
def model_fits(params_b, bits, mem_gb):
    return model_mem_gb(params_b, bits) <= mem_gb
@_r(59)
def split_buys_memory_not_speed(single_tok_s, split_tok_s):
    """Recorded finding: 32B split RPC buys memory, not speed."""
    return {"faster": split_tok_s > single_tok_s,
            "note": "split buys memory, not speed" if split_tok_s <= single_tok_s else "split faster"}
@_r(60)
def daily_single_offload(model_gb, local_gb):
    return offload_decision(model_gb, local_gb) == "local"

# --- 61-70 fan / thermal sync ---
@_r(61)
def fan_sync_ok(a_pct, b_pct, tol=5): return abs(a_pct - b_pct) <= tol
@_r(62)
def fan_target(temp_c, curve=((50, 30), (70, 60), (85, 90), (95, 100))):
    for t, pct in curve:
        if temp_c <= t: return pct
    return 100
@_r(63)
def temp_classify(temp_c):
    return "cool" if temp_c < 60 else "warm" if temp_c < 80 else "hot" if temp_c < 95 else "critical"
@_r(64)
def throttle_needed(temp_c, limit=95): return temp_c >= limit
@_r(65)
def power_cap_watts(temp_c, base=200):
    return base if temp_c < 85 else int(base * 0.8) if temp_c < 95 else int(base * 0.6)
@_r(66)
def fan_hysteresis(current_pct, target_pct, band=3):
    return current_pct if abs(target_pct - current_pct) < band else target_pct
@_r(67)
def sensor_stale(last_ms, now_ms, limit=5000): return now_ms - last_ms > limit
@_r(68)
def thermal_alert(temp_c):
    return "critical" if temp_c >= 95 else "warn" if temp_c >= 85 else "ok"
@_r(69)
def cooldown_seconds(temp_c):
    return 0 if temp_c < 80 else 30 if temp_c < 95 else 120
@_r(70)
def safe_to_run(temp_c, sensor_ok=True):
    return sensor_ok and temp_c < 95

# --- 71-80 accounting (capacity != use) ---
@_r(71)
def ledger_entry(job_id, node, seconds, served=True):
    return {"job": job_id, "node": node, "seconds": seconds, "served": served}
@_r(72)
def utilization(busy_seconds, window_seconds):
    return round(busy_seconds / window_seconds, 4) if window_seconds else 0.0
@_r(73)
def idle_detect(util, threshold=0.02): return util < threshold
@_r(74)
def served_calls(entries): return sum(1 for e in entries if e.get("served"))
@_r(75)
def efficiency(work_done, node_seconds):
    return round(work_done / node_seconds, 3) if node_seconds else 0.0
@_r(76)
def speedup(single_seconds, mesh_seconds):
    return round(single_seconds / mesh_seconds, 3) if mesh_seconds else 0.0
@_r(77)
def overhead_ratio(mesh_seconds, ideal_seconds):
    return round(mesh_seconds / ideal_seconds, 3) if ideal_seconds else 0.0
@_r(78)
def accounting_report(entries, window_seconds):
    busy = sum(e["seconds"] for e in entries if e.get("served"))
    util = utilization(busy, window_seconds)
    return {"served": served_calls(entries), "busy_seconds": busy,
            "utilization": util, "idle": idle_detect(util)}
@_r(79)
def honesty_check(claimed_used, entries):
    """Claiming use with zero served calls is the recorded failure mode."""
    return not (claimed_used and served_calls(entries) == 0)
@_r(80)
def capacity_vs_use(nodes, entries, window_seconds):
    rep = accounting_report(entries, window_seconds)
    return {"capacity_nodes": len(nodes), **rep}

# --- 81-90 resilience ---
@_r(81)
def reassign_plan(failed_node, assignments, nodes):
    alive = [n["name"] for n in rank_nodes(nodes) if n["name"] != failed_node]
    if not alive: return []
    orphaned = [c for c, n in assignments if n == failed_node]
    return [(c, alive[i % len(alive)]) for i, c in enumerate(orphaned)]
@_r(82)
def partial_result_ok(done, total, min_ratio=0.9):
    return total > 0 and done / total >= min_ratio
@_r(83)
def checkpoint_due(done_chunks, every=10):
    return done_chunks > 0 and done_chunks % every == 0
@_r(84)
def idempotent_key(job_id, chunk_idx):
    return hashlib.sha256(f"{job_id}:{chunk_idx}".encode()).hexdigest()[:16]
@_r(85)
def duplicate_result(key, seen_keys): return key in seen_keys
@_r(86)
def quorum_ok(acks, total):
    return total > 0 and acks > total / 2
@_r(87)
def split_brain_guard(leaders): return len(set(leaders)) <= 1
@_r(88)
def clock_skew_ok(skew_ms, limit=1000): return abs(skew_ms) <= limit
@_r(89)
def lease_expiry_action(expired, job_done):
    return "none" if job_done else "reassign" if expired else "wait"
@_r(90)
def recovery_plan(failed, assignments, nodes):
    return {"failed": failed, "reassign": reassign_plan(failed, assignments, nodes),
            "alert": not bool(reassign_plan(failed, assignments, nodes))}

# --- 91-100 CLI / catalog ---
@_r(91)
def help_text():
    return ("DayMesh·帝江 core v" + VERSION + "\n"
            "  status --json | doctor | catalog --json | plan --json | selftest --json\n")
@_r(92)
def status_dict(nodes=None, entries=None, window_seconds=3600):
    nodes, entries = nodes or [], entries or []
    return {"ok": True, "app": "DayMesh", "version": VERSION,
            "nodes": [n["name"] for n in rank_nodes(nodes)],
            **capacity_vs_use(nodes, entries, window_seconds)}
@_r(93)
def doctor_report(nodes=None, entries=None):
    st = status_dict(nodes, entries)
    return (f"DayMesh·帝江 v{VERSION} nodes={st['capacity_nodes']} served={st['served']} "
            f"util={st['utilization']} idle={st['idle']}")
@_r(94)
def catalog():
    return [{"round": n, "version": version_of_round(n), "name": name}
            for n, name in sorted(CATALOG)]
@_r(95)
def version_of_round(n): return "2.0.0" if n >= 100 else f"1.{n // 10}.{n % 10}"
@_r(96)
def plan_dry_run(job, nodes):
    chunks = split_chunks(job["work"], max(1, len(nodes)))
    return {"job": job["id"], "chunks": chunks,
            "assignments": assign_greedy(chunks, nodes), "dry_run": True}
@_r(97)
def validate_config(cfg):
    errs = []
    if not cfg.get("pool_root"): errs.append("pool_root")
    if cfg.get("probe_timeout", 25) < 25: errs.append("probe-timeout<25s")
    return errs
@_r(98)
def exit_code(ok): return 0 if ok else 1
@_r(99)
def summary_card(nodes=None, entries=None):
    st = status_dict(nodes, entries)
    return f"DayMesh·帝江 v{VERSION} nodes={st['nodes']} served={st['served']} idle={st['idle']}"
@_r(100)
def skill_doc_check(text):
    return all(s in text for s in ("DayMesh", "帝江", "status --json"))

def selftest_checks():
    nodes = [{"name": "mac", "cores": 12, "mem_gb": 32, "gpu": True, "gpu_gflops": 1000},
             {"name": "jy", "cores": 16, "mem_gb": 32, "gpu": True, "gpu_gflops": 2000}]
    return {"nodes": rank_nodes(nodes)[0]["name"] == "jy",
            "assign": len(assign_greedy([10, 20], nodes)) == 2,
            "topo": topo_order({"b": ["a"], "a": []}) == ["a", "b"],
            "honesty": not honesty_check(True, []),
            "fan": fan_sync_ok(80, 79),
            "split": layers_split(10, [16, 16], 1.0) == [10, 0]}

if __name__ == "__main__":
    import sys
    cmd = sys.argv[1] if len(sys.argv) > 1 else "--help"
    if cmd == "--help": print(help_text())
    elif cmd == "status": print(json.dumps(status_dict(), ensure_ascii=False))
    elif cmd == "doctor": print(doctor_report())
    elif cmd == "catalog": print(json.dumps(catalog(), ensure_ascii=False))
    elif cmd == "selftest":
        c = selftest_checks(); print(json.dumps({"ok": all(c.values()), "checks": c}))
    elif cmd == "plan":
        print(json.dumps(plan_dry_run({"id": "demo", "work": 100},
              [{"name": "mac", "cores": 12, "mem_gb": 32}]), ensure_ascii=False))
    else: print(help_text()); raise SystemExit(2)
