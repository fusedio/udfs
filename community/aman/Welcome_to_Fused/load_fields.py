@fused.udf
def udf(limit: int = 50):
    import geopandas as gpd

    fields = gpd.read_parquet("s3://fused-asset/misc/sample/farm_200.parquet")
    fields = fields.rename(columns={"id": "field_id", "admin:subdivision_code": "state"})
    fields["year"] = fields["determination:datetime"].dt.year.astype(str)
    fields["acres"] = (fields["metrics:area"].astype(float) / 4046.86).round(1)
    fields["perimeter_km"] = (fields["metrics:perimeter"].astype(float) / 1000).round(2)
    fields = fields[["field_id", "state", "year", "acres", "perimeter_km", "geometry"]]

    return fields.head(limit) if limit else fields
