# File: crawl_queue.py
"""
O(1) Depth-Bucketed Hash Queue for Graph Traversal
==================================================
Replaces O(N) linear list scans when enqueueing or promoting thousands of
followers at Depth 2+ with O(1) dictionary lookups and O(1) per-depth counters.
"""

import random


class CrawlQueue:
    """
    Maintains per-depth hash buckets (`buckets[depth][low_username] = username`)
    and a lookup table (`user_depth[low_username] = depth`) for instant O(1)
    enqueueing, depth promotion, popping, and per-depth queue counting.
    """

    def __init__(self, initial_items=None):
        self.buckets = {}
        self.user_depth = {}
        if initial_items:
            for uname, depth in initial_items:
                self.enqueue(uname, int(depth))

    def __len__(self):
        return len(self.user_depth)

    def __bool__(self):
        return bool(self.user_depth)

    def enqueue(self, username, candidate_depth, visited_set=None):
        low = username.lower()
        if visited_set is not None and low in visited_set:
            return

        existing_depth = self.user_depth.get(low)
        if existing_depth is None:
            self.user_depth[low] = candidate_depth
            bucket = self.buckets.get(candidate_depth)
            if bucket is None:
                bucket = {}
                self.buckets[candidate_depth] = bucket
            bucket[low] = username
        elif candidate_depth < existing_depth:
            old_bucket = self.buckets.get(existing_depth)
            if old_bucket:
                old_bucket.pop(low, None)
                if not old_bucket:
                    self.buckets.pop(existing_depth, None)
            self.user_depth[low] = candidate_depth
            new_bucket = self.buckets.get(candidate_depth)
            if new_bucket is None:
                new_bucket = {}
                self.buckets[candidate_depth] = new_bucket
            new_bucket[low] = username

    def min_depth(self):
        return min(self.buckets.keys()) if self.buckets else None

    def max_depth(self):
        return max(self.buckets.keys()) if self.buckets else None

    def count_at_depth(self, depth):
        bucket = self.buckets.get(depth)
        return len(bucket) if bucket else 0

    def peek(self, order_mode="lowest_depth_first"):
        if not self.buckets:
            return None, None
        if order_mode in ("lowest_depth_first", "fifo"):
            d = min(self.buckets.keys())
            low_k = next(iter(self.buckets[d]))
            return self.buckets[d][low_k], d
        elif order_mode == "deepest_first":
            d = max(self.buckets.keys())
            low_k = next(reversed(self.buckets[d]))
            return self.buckets[d][low_k], d
        else:
            d = min(self.buckets.keys())
            low_k = next(iter(self.buckets[d]))
            return self.buckets[d][low_k], d

    def pop(self, order_mode="lowest_depth_first"):
        if not self.buckets:
            return None, None
        if order_mode in ("lowest_depth_first", "fifo"):
            d = min(self.buckets.keys())
            bucket = self.buckets[d]
            low_k = next(iter(bucket))
            uname = bucket.pop(low_k)
        elif order_mode == "deepest_first":
            d = max(self.buckets.keys())
            bucket = self.buckets[d]
            low_k, uname = bucket.popitem()
        elif order_mode == "random":
            d = random.choice(list(self.buckets.keys()))
            bucket = self.buckets[d]
            low_k = random.choice(list(bucket.keys()))
            uname = bucket.pop(low_k)
        else:
            d = min(self.buckets.keys())
            bucket = self.buckets[d]
            low_k = next(iter(bucket))
            uname = bucket.pop(low_k)

        if not bucket:
            self.buckets.pop(d, None)
        self.user_depth.pop(low_k, None)
        return uname, d

    def to_list(self):
        result = []
        for d in sorted(self.buckets.keys()):
            for uname in self.buckets[d].values():
                result.append((uname, d))
        return result