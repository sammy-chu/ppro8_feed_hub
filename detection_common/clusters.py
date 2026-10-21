from dataclasses import dataclass
from decimal import Decimal


@dataclass
class Cluster:
    price: str
    size: int
    count: int
    first_index: int
    last_index: int
    noise_gap_count: int
    members: list

    def evidence(self):
        members = self.members
        first_time = members[0].event_time
        last_time = members[-1].event_time
        duration_ms = round((last_time - first_time) * 1000)
        matched = missing = outside = 0
        bids, asks = [], []
        for t in members:
            if t.quote_source == 'missing' or not t.bid or not t.ask:
                missing += 1
            elif t.inside_spread():
                matched += 1
                bids.append(Decimal(t.bid))
                asks.append(Decimal(t.ask))
            else:
                outside += 1
        l1_valid = matched == len(members)
        raw_ticks = [t.dump() for t in (members if len(members) <= 100
                                         else members[:50] + members[-50:])]
        truncated = len(members) > 100
        return dict(
            price=self.price, size=self.size, count=self.count,
            first_index=self.first_index, last_index=self.last_index,
            noise_gap_count=self.noise_gap_count,
            first_trade_id=members[0].trade_id, last_trade_id=members[-1].trade_id,
            first_time=first_time, last_time=last_time, duration_ms=duration_ms,
            side=members[-1].side, side_source=members[-1].side_source,
            l1_valid=l1_valid,
            bid_min=str(min(bids)) if bids else None,
            ask_max=str(max(asks)) if asks else None,
            raw_ticks=raw_ticks,
            truncated=truncated,
            detector='same_price_size_cluster',
            checks=dict(same_price=True, same_size=True, min_count_passed=True,
                        time_window_passed=True, gap_limit_passed=True,
                        l1_spread_passed=l1_valid),
            metrics=dict(price=self.price, size=self.size, count=self.count,
                         duration_ms=duration_ms, noise_gap_count=self.noise_gap_count),
            l1=dict(matched_quotes=matched, missing_quotes=missing, outside_spread=outside),
        )


def find_same_price_size_clusters(ticks, *, window_ms, min_count, min_size=None,
                                  max_gap_count=0, window_ticks=None, member_filter=None):
    """Return maximal candidates per first member, retaining original noise indices."""
    if window_ms < 0 or min_count < 2 or max_gap_count < 0:
        raise ValueError('Invalid cluster limits')
    if window_ticks is not None and window_ticks < min_count:
        raise ValueError('window_ticks must cover min_count')
    groups = {}
    for i,t in enumerate(ticks):
        if (min_size is None or t.size >= min_size) and (member_filter is None or member_filter(t)):
            groups.setdefault((Decimal(t.price),t.size),[]).append(i)
    result = []
    for indices in groups.values():
        right, emitted_last = 0, -1
        for left,i in enumerate(indices):
            right = max(right,left)
            while right+1 < len(indices):
                j = indices[right+1]
                count = right+2-left
                gaps = j-i+1-count
                if gaps > max_gap_count or (window_ticks is not None and j-i >= window_ticks) \
                        or (ticks[j].event_time-ticks[i].event_time)*1000 > window_ms+0.0001:
                    break
                right += 1
            last = indices[right]
            count = right-left+1
            if count >= min_count and last > emitted_last:
                members = [ticks[n] for n in indices[left:right+1]]
                result.append(Cluster(ticks[i].price,ticks[i].size,count,i,last,
                                      last-i+1-count,members))
                emitted_last = last
    result.sort(key=lambda c:c.first_index)
    return result
