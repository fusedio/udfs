@fused.udf
def udf(path: str = "fd://welcome_to_fused/fields_over_50_acres.parquet"):
    import geopandas as gpd
    import pandas as pd

    if not fused.api.list(path):
        return pd.DataFrame({"message": [f"Nothing at {path} yet: click 'Save fields to my bucket' first."]})

    return gpd.read_parquet(path)
