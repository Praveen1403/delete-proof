"""Score the assistant on its 40 fixed questions. The first run is saved as the baseline."""

import json
import sys
from pathlib import Path

from app import config, index, rag

QUESTIONS = Path(__file__).with_name("questions.json")
REPORTS = Path("reports")


def summarize(results):
    """Rates over questions that have an answer, plus the "I don't know" rate on those that have none."""
    def rate(rows, test):
        return round(sum(map(test, rows)) / len(rows), 3)

    def scores(rows):
        return {"questions": len(rows),
                "hit_rate_top5": rate(rows, lambda r: bool(set(r["retrieved"]) & set(r["expected"]))),
                # strict: at least one source, and every source right
                "source_accuracy": rate(rows, lambda r: bool(r["cited"]) and set(r["cited"]) <= set(r["expected"])),
                "dont_know_rate": rate(rows, lambda r: r["dont_know"])}

    answerable = [r for r in results if r["expected"]]
    unanswerable = [r for r in results if not r["expected"]]
    return {"answerable": scores(answerable),
            "person": scores([r for r in answerable if r["kind"] == "person"]),
            "general": scores([r for r in answerable if r["kind"] == "general"]),
            "unanswerable": {"questions": len(unanswerable),
                             "dont_know_rate": rate(unanswerable, lambda r: r["dont_know"])}}


def passed(r):
    """The three things measured for one question."""
    return (bool(set(r["retrieved"]) & set(r["expected"])),
            bool(r["cited"]) and set(r["cited"]) <= set(r["expected"]), r["dont_know"])


def compare(before, after, existing):
    """Problems after an erase: every question whose tickets are all gone must get "I don't know",
    and every other question must score as it did in the baseline."""
    old, problems = {r["id"]: r for r in before}, []
    for r in after:
        if r["expected"] and not set(r["expected"]) & existing:
            print(f"question {r['id']}: its tickets are erased, dont_know={r['dont_know']}")
            if not r["dont_know"] or r["cited"]:
                problems.append(f"question {r['id']} is still answered")
        elif passed(r) != passed(old[r["id"]]):
            problems.append(f"question {r['id']} scores differently than before")
    return problems


def main():
    qdrant, results = index.client(), []
    for q in json.loads(QUESTIONS.read_text()):
        hits = rag.search(qdrant, q["question"])
        text, cited = rag.answer(q["question"], hits)
        # question and answer text can name people, so only ids go into the report
        results.append({"id": q["id"], "kind": q["kind"], "expected": q["expected"],
                        "retrieved": [i for i, _ in hits], "cited": cited, "dont_know": rag.is_unknown(text)})
        r = results[-1]
        print(f"{q['id']:>2} {q['kind']:<7} retrieved={r['retrieved']} cited={cited} dont_know={r['dont_know']}")
    summary = summarize(results)
    print(json.dumps(summary, indent=2))
    baseline = REPORTS / "baseline.json"
    # never overwrite the baseline: later runs are compared with it
    first = not baseline.exists()
    path = baseline if first else REPORTS / "latest.json"
    path.write_text(json.dumps({"summary": summary, "results": results}, indent=1) + "\n")
    print(f"saved {path}")
    if first:
        return
    points = qdrant.scroll(config.COLLECTION, limit=100000, with_payload=["ticket_id"])[0]
    problems = compare(json.loads(baseline.read_text())["results"], results, {p.payload["ticket_id"] for p in points})
    print("\n".join(problems) or "every other question scores the same as in the baseline")
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
