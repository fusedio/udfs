@fused.udf
def udf(
    state_fips: str='53', 
    county_fips: str='055',  # San Juan County, WA
    year: int=2024, 
    max_cloud_cover: int=20, 
    resolution: int=500
):
    ndvi_udf = fused.load('ndvi_county_month')

    # Build arg list for 12 months
    arg_list = [
        dict(state_fips=state_fips, county_fips=county_fips, year=year, month=m,
             max_cloud_cover=max_cloud_cover, resolution=resolution)
        for m in range(1, 13)
    ]

    # Run all 12 months in parallel
    pool = ndvi_udf.map(
        arg_list,
        max_workers=4,  # limit concurrency to avoid Planetary Computer rate limits
    )
    results = pool.collect()

    return results