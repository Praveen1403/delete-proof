import json

from app.eval import QUESTIONS, compare, summarize
from app.generate import generate
from app.rag import is_unknown


def test_questions_are_40_and_expected_tickets_are_right():
    customers, tickets = generate()
    questions = json.loads(QUESTIONS.read_text())
    assert [q["id"] for q in questions] == list(range(1, 41))
    assert [q["kind"] for q in questions] == ["person"] * 20 + ["general"] * 20
    people = set()
    for q in questions[:20]:
        [cid] = [c[0] for c in customers if any(v in q["question"] for v in c)]
        people.add(cid)
        assert q["expected"] == [t[0] for t in tickets if t[1] == cid]
    assert len(people) == 20
    for q in questions[20:36]:
        product, issue = q["about"]
        assert q["expected"] == [t[0] for t in tickets if f"my {product} {issue}." in t[3]] != []
    assert all(q["expected"] == [] for q in questions[36:])


def test_summarize():
    def row(kind, expected, retrieved, cited, dont_know=False):
        return {"kind": kind, "expected": expected, "retrieved": retrieved, "cited": cited, "dont_know": dont_know}

    s = summarize([row("person", [1, 2], [1, 9], [1]),
                   row("person", [3], [8, 9], [], True),
                   row("general", [4], [4, 5], [4, 5]),   # one wrong source
                   row("general", [], [6], [], True)])
    assert s["person"] == {"questions": 2, "hit_rate_top5": 0.5, "source_accuracy": 0.5, "dont_know_rate": 0.5}
    assert s["general"] == {"questions": 1, "hit_rate_top5": 1.0, "source_accuracy": 0.0, "dont_know_rate": 0.0}
    assert s["answerable"]["questions"] == 3
    assert s["unanswerable"] == {"questions": 1, "dont_know_rate": 1.0}


def test_is_unknown():
    assert is_unknown("I don’t know.") and is_unknown("I don't know")
    assert not is_unknown("The router was replaced.")


def test_compare_wants_no_answer_for_the_erased_and_no_change_for_others():
    def row(i, retrieved, cited, dont_know=False):
        return {"id": i, "expected": [i], "retrieved": retrieved, "cited": cited, "dont_know": dont_know}

    before = [row(1, [1], [1]), row(2, [2], [2])]
    assert compare(before, [row(1, [9], [], True), row(2, [2], [2])], existing={2}) == []
    assert len(compare(before, [row(1, [9], [9]), row(2, [9], [9])], existing={2})) == 2
