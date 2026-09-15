"""Independent arithmetic oracle for the frozen one/two-row-per-group scale corpus.

Reads no Delta, Parquet, Arrow or SQL engine output. Values follow the existing
spill fixture generator. Scores and averages are exact multiples of 1/16 for
this geometry; rejecting larger groups avoids an undeclared rounding tolerance.
"""
import argparse
import json
from pathlib import Path


def scaled_decimal(numerator, denominator):
    assert denominator in (8, 16)
    whole, fraction = divmod(numerator * (10000 // denominator), 10000)
    return f"{whole}.{fraction:04d}".rstrip("0").rstrip(".")


def expected_queries(row_count, group_count):
    if (type(row_count) is not int or type(group_count) is not int
            or not 0 < group_count <= row_count <= 2 * group_count
            or row_count > 2**26):
        raise ValueError("requires integer dimensions, 1-2 rows/group, at most 2**26 rows")
    aggregates = [[0, 0, 0] for _ in range(min(group_count, 256))]
    states = [[0, 0, None, None] for _ in aggregates]
    sorts = [[0, 0] for _ in aggregates]
    preceding = 0
    # Fixed-width hexadecimal group keys sort in numeric group order. Descending
    # groups occupy contiguous ROW_NUMBER positions, with row_id breaking ties.
    for group in range(group_count - 1, -1, -1):
        bucket = group % 256
        rows = range(group, row_count, group_count)
        count = len(rows)
        quantity = sum(row % 17 + 1 for row in rows)
        score_eighths = sum(row % 1000 for row in rows)
        aggregates[bucket][0] += 1
        aggregates[bucket][1] += quantity
        aggregates[bucket][2] += score_eighths
        states[bucket][1] += score_eighths * (2 // count)
        for row in rows:
            if row % 7:
                value = row % 101
                states[bucket][0] += 1
                current_min, current_max = states[bucket][2:]
                states[bucket][2] = value if current_min is None else min(current_min, value)
                states[bucket][3] = value if current_max is None else max(current_max, value)
        sorts[bucket][0] += count
        sorts[bucket][1] += count * (2 * preceding + count + 1) // 2
        preceding += count

    def encoded(value):
        return None if value is None else str(value)

    specs = [
        ("aggregate", ["bucket", "group_count", "quantity_sum", "score_sum"],
         [[bucket, groups, quantity, scaled_decimal(score, 8)] for bucket, (groups, quantity, score) in enumerate(aggregates)]),
        ("aggregate_states", ["bucket", "non_null_count", "average_score_sum", "minimum_nullable", "maximum_nullable"],
         [[bucket, count, scaled_decimal(average, 16), low, high] for bucket, (count, average, low, high) in enumerate(states)]),
        ("external_sort", ["bucket", "row_count", "sorted_position_sum"],
         [[bucket, count, positions] for bucket, (count, positions) in enumerate(sorts)]),
    ]
    return [dict(id=name, columns=columns, rows=[[encoded(value) for value in row] for row in rows])
            for name, columns, rows in specs]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    corpus = json.loads(Path(__file__).with_name("full-stack-scale-corpus.json").read_text())
    cells = {cell["id"]: cell for cell in corpus["cells"]}
    parser.add_argument("cell_id", choices=cells)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    cell = cells[args.cell_id]
    files, rows = cell["active_files"], cell["rows_per_file"]
    if files * rows != cell["row_count"]:
        raise ValueError("corpus descriptor row count does not match file layout")
    if files * (89 * rows + 4 + (rows + 7) // 8) != cell["logical_arrow_payload_bytes"]:
        raise ValueError("corpus descriptor logical bytes do not match file layout")
    report = dict(schema_version=1, fixture_revision="browser-external-memory-v1",
                  queries=expected_queries(cell["row_count"], cell["group_count"]))
    with args.output.open("x") as stream:
        json.dump(report, stream, indent=2, allow_nan=False)
        stream.write("\n")


if __name__ == "__main__":
    main()
