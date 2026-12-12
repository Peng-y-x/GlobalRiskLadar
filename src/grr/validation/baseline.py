"""Count-only per-cell baseline from as-published event counts (Person 2 input)."""
from datetime import date, timedelta
def prior_rank(counts,day,minimum=300):
    """Empirical CDF (ties inclusive) of current count against eligible prior days; no future."""
    value=counts.get(day)
    history=[v for d,v in counts.items() if day-timedelta(days=365)<=d<day and v is not None]
    if value is None or len(history)<minimum:return None
    return 100*sum(v<=value for v in history)/len(history)
