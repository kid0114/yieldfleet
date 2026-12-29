"""Log merge and replicated-commit calculations."""

from copy import deepcopy
from typing import Dict, List, Optional, Tuple


def entry_term(log: List[dict], index: int) -> int:
    if index <= 0:
        return 0
    if index > len(log):
        return -1
    return int(log[index - 1]["term"])


def prefix_matches(log: List[dict], index: int, term: int) -> bool:
    return index == 0 or (index <= len(log) and entry_term(log, index) == term)


def merge_entries(log: List[dict], previous_index: int, incoming: List[dict]) -> Tuple[List[dict], bool]:
    merged = deepcopy(log)
    changed = False
    for offset, entry in enumerate(incoming):
        index = previous_index + offset
        if index < len(merged):
            if int(merged[index]["term"]) != int(entry["term"]):
                merged = merged[:index]
                merged.extend(deepcopy(incoming[offset:]))
                changed = True
                break
        else:
            merged.extend(deepcopy(incoming[offset:]))
            changed = True
            break
    end = previous_index + len(incoming)
    if incoming and end < len(merged):
        merged = merged[:end]
        changed = True
    return merged, changed


def majority_commit_index(
    log: List[dict],
    match_index: Dict[str, int],
    node_count: int,
    current_term: int,
) -> Optional[int]:
    replicated = sorted((max(0, int(value)) for value in match_index.values()), reverse=True)
    if len(replicated) < node_count:
        return None
    candidate = replicated[node_count // 2]
    if candidate <= 0 or candidate > len(log):
        return None
    return candidate


def commands_through(log: List[dict], commit_index: int) -> List[object]:
    return [deepcopy(entry["command"]) for entry in log[: max(0, commit_index)]]
