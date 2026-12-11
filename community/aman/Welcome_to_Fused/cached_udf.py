@fused.udf(cache_max_age="1h")
def udf(val: int = 7):
    import time
    from datetime import datetime, timezone
    import pandas as pd

    time.sleep(5)

    return pd.DataFrame(
        {
            "val": [val],
            "result": [val * 10],
            "computed_at": [datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")],
        }
    )
