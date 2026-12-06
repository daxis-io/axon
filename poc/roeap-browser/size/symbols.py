"""Summarize llvm-nm -S text symbols from a names-bearing WASM on stdin."""

import json
import re
import sys
from collections import Counter

groups = Counter()
instances = Counter()
size_by_name = Counter()
for line in sys.stdin:
    parts = line.split(maxsplit=3)
    if len(parts) != 4 or parts[2].lower() != "t":
        continue
    size = int(parts[1], 16)
    name = parts[3].strip()
    prefix = re.match(r"<*(\w+)::", name)
    group = prefix[1] if prefix else "(other)"
    groups[group] += size
    instances[group] += 1
    size_by_name[re.sub(r"::h[0-9a-f]{16}(?:\[\d+\])?$", "", name)] += size

if not groups:
    sys.exit("no named text symbols; use the bindgen output before name removal")
print(
    json.dumps(
        {
            "text_symbol_bytes": sum(groups.values()),
            "text_symbols": instances.total(),
            "largest_prefixes": [
                {"prefix": group, "bytes": size, "symbols": instances[group]}
                for group, size in groups.most_common(15)
            ],
            "largest_names_combining_hash_suffixes": dict(size_by_name.most_common(10)),
        },
        indent=2,
    )
)
