"""Election arithmetic and log freshness comparisons."""

from typing import Iterable, List


def last_log_index(log: List[dict]) -> int:
    return len(log)


def last_log_term(log: List[dict]) -> int:
    if not log:
        return 0
    return int(log[-1]["term"])


def log_is_up_to_date(candidate_term: int, candidate_index: int, local_log: List[dict]) -> bool:
    local_index = last_log_index(local_log)
    local_term = last_log_term(local_log)
    if candidate_index != local_index:
        return candidate_index > local_index
    return candidate_term >= local_term


def has_majority(votes: Iterable[str], node_count: int) -> bool:
    return len(votes) * 2 > node_count


def election_timeout(node_index: int, seed: int = 0) -> int:
    return 30 + 30 * node_index + seed % 3


def heartbeat_interval() -> int:
    return 3
