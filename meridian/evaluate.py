"""Score mapping providers on labelled formats.

Run: .venv/bin/python -m meridian.evaluate

A field counts as correct when the proposed mapping produces the same value as
the labelled one on every sample, so source naming does not matter.
"""

import json
from pathlib import Path

from dotenv import load_dotenv

from meridian import baseline, providers
from meridian.mappings import FieldRule, MappingSpec, parse_record, read_field

EVAL_DIR = Path(__file__).resolve().parent.parent / "db" / "eval"


def values(spec: MappingSpec, target: str, samples: list[str]) -> list | None:
    try:
        return [
            read_field(parse_record(spec, s.encode()), spec, target) for s in samples
        ]
    except Exception:
        return None


def same(a: list, b: list | None) -> bool:
    if b is None:
        return False
    return all(
        abs(x - y) <= 1e-6 * max(1, abs(x))
        if isinstance(x, (int, float)) and isinstance(y, (int, float))
        else x == y  # different types are never equal
        for x, y in zip(a, b)
    )


def score(proposed: dict, expected: dict, samples: list[str]) -> dict:
    """Credit each field on its own, so a partly right mapping is not zero.

    "usable" says separately whether the whole spec would be accepted.
    """
    truth = MappingSpec.model_validate(expected)
    wanted = set(truth.fields)
    try:
        MappingSpec.model_validate(proposed)
        usable = True
    except Exception:
        usable = False

    guessed, correct = proposed.get("fields", {}), 0
    for target in wanted & set(guessed):
        try:
            one = MappingSpec.model_construct(
                format=proposed["format"],
                columns=proposed.get("columns"),
                fields={target: FieldRule.model_validate(guessed[target])},
            )
        except Exception:
            continue
        correct += same(values(truth, target, samples), values(one, target, samples))
    return {
        "correct": correct,
        "expected": len(wanted),
        "spurious": len(set(guessed) - wanted),
        "usable": usable,
    }


def evaluate(propose, formats: dict) -> dict:
    results = {}
    for name, data in formats.items():
        try:
            proposed = propose(data["samples"])
        except Exception as error:
            print(f"  {name}: no proposal ({error})")
            proposed = {}
        results[name] = score(proposed, data["expected"], data["samples"])
    return results


def summary(results: dict) -> dict:
    total = sum(r["expected"] for r in results.values())
    correct = sum(r["correct"] for r in results.values())
    return {
        "formats": len(results),
        "fields_correct": correct,
        "fields_expected": total,
        "accuracy": correct / total,
        "formats_fully_correct": sum(
            r["correct"] == r["expected"] and not r["spurious"] for r in results.values()
        ),
        "usable_specs": sum(r["usable"] for r in results.values()),
        "spurious_fields": sum(r["spurious"] for r in results.values()),
    }


def load_formats(directory: Path = EVAL_DIR) -> dict:
    return {p.stem: json.loads(p.read_text()) for p in sorted(directory.glob("*.json"))}


def main() -> None:
    load_dotenv()
    formats = load_formats()
    methods = {"name-matching baseline": baseline.propose}
    provider = providers.get_provider()
    if isinstance(provider, providers.ClaudeProvider):
        methods[provider.name] = provider.propose
    else:
        print("No API key: only the baseline is scored. The fake provider holds")
        print("recorded answers, so scoring it would measure nothing.\n")
    for name, propose in methods.items():
        print(name)
        results = evaluate(propose, formats)
        for fmt, r in results.items():
            print(f"  {fmt:18} {r['correct']:2}/{r['expected']:2} fields")
        print(" ", json.dumps(summary(results)), "\n")


if __name__ == "__main__":
    main()
