from datetime import datetime, timezone

import pytest

from meridian import baseline
from meridian.evaluate import evaluate, load_formats, score, summary
from meridian.mappings import MappingSpec, apply_mapping

FORMATS = load_formats()
LATER = datetime(2027, 1, 1, tzinfo=timezone.utc)


@pytest.mark.parametrize("name", FORMATS)
def test_every_label_reads_every_sample(name):
    data = FORMATS[name]
    spec = MappingSpec.model_validate(data["expected"])
    for line in data["samples"]:
        apply_mapping(spec, 1, name, line.encode(), LATER)


def test_the_truth_scores_full_marks():
    truth = {data["samples"][0]: data["expected"] for data in FORMATS.values()}
    result = summary(evaluate(lambda samples: truth[samples[0]], FORMATS))
    assert result["accuracy"] == 1
    assert result["formats_fully_correct"] == len(FORMATS) == 10


def test_a_missing_unit_and_an_extra_field_are_counted():
    data = FORMATS["imperial_hidden"]
    fields = {k: dict(v) for k, v in data["expected"]["fields"].items()}
    del fields["speed_kmh"]["unit"]
    fields["heading_deg"] = {"path": "idx"}
    result = score({**data["expected"], "fields": fields}, data["expected"],
                   data["samples"])
    assert result["correct"] == result["expected"] - 1
    assert result["spurious"] == 1


def test_baseline_is_worse_than_perfect():
    result = summary(evaluate(baseline.propose, FORMATS))
    assert 0 < result["accuracy"] < 1
