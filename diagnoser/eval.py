import json, sys, time
from collections import defaultdict
from cluster import Cluster
from scenarios import SCENARIOS
from agent import run_agent

RUNS = int(sys.argv[1]) if len(sys.argv) > 1 else 3
SETTLE = 6  # seconds for the cluster to react to the fault (election timeout is 1.5-2s)

results = []
for name, inject in SCENARIOS.items():
    for i in range(RUNS):
        c = Cluster()
        try:
            c.start()
            c.wait_all_up()
            c.put(c.wait_stable_leader(), "k", "v")
            truth = inject(c)
            time.sleep(SETTLE)
            out = run_agent(c)
            results.append({"scenario": name, "run": i, "truth": truth, **out,
                            "correct": out["category"] == truth})
            mark = "OK " if results[-1]["correct"] else "BAD"
            print(f"{mark} {name}#{i}: truth={truth} got={out['category']} ({out['tool_calls']} calls)")
        except Exception as e:
            print(f"ERR {name}#{i}: {e}")
        finally:
            c.shutdown()

by = defaultdict(lambda: [0, 0])
for r in results:
    by[r["scenario"]][0] += r["correct"]
    by[r["scenario"]][1] += 1
print("\n--- accuracy ---")
for s, (ok, n) in by.items():
    print(f"{s:15} {ok}/{n}")
print(f"{'overall':15} {sum(r['correct'] for r in results)}/{len(results)}")

print("\n--- failures ---")
for r in results:
    if not r["correct"]:
        print(f"{r['scenario']}#{r['run']}: truth={r['truth']} got={r['category']}\n  {r['explanation']}")

json.dump(results, open("results.json", "w"), indent=2)