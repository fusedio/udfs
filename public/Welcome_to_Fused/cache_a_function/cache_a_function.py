@fused.udf
def udf(min_acres: float = 50):
    import time
    import geopandas as gpd
    import pandas as pd

    @fused.cache
    def read_fields(path):
        time.sleep(3)
        return gpd.read_parquet(path)

    t0 = time.time()
    fields = read_fields("s3://fused-asset/misc/sample/farm_200.parquet")
    load_seconds = round(time.time() - t0, 2)

    acres = fields["metrics:area"].astype(float) / 4046.86
    return pd.DataFrame(
        {
            "min_acres": [min_acres],
            "fields": [int((acres >= float(min_acres)).sum())],
            "load_seconds": [load_seconds],
        }
    )
