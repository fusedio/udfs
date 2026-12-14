def era5_files(month, bounds):
    """One month of Fused's ERA5 daily data on Source Cooperative is split into one file per H3 res-1 cell
    (about the size of a large country). This returns only the files that cover `bounds`."""
    import h3
    import shapely

    w, s, e, n = bounds
    cells = h3.geo_to_cells(shapely.box(w - 1, s - 1, e + 1, n + 1), 3)
    folder = f"s3://us-west-2.opendata.source.coop/fused/era5-hex/era5_daily/month={month}"
    return sorted({f"{folder}/{h3.cell_to_parent(c, 1)}.parquet" for c in cells})


@fused.udf
def udf(month='2024-05',
    bounds:fused.types.Bounds=[-130, 25, -60, 50],
    hex_res: int = 4
):
    files = era5_files(month, bounds)

    # This loads DuckDB with the spatial & H3 extensions directly
    common = fused.load("https://github.com/fusedio/udfs/tree/56ec615/public/common/")
    con = common.duckdb_connect() 

    query = f"""
        WITH sampled AS MATERIALIZED (
            SELECT hex, t2m_mean
            FROM read_parquet({files})
            WHERE (hex >> 24) & 63 = 0   -- keep 1 hex in 49 (the centre hex 7 of each hex 5): ERA5's 27km grid is much coarser than hex 7
        )
        SELECT  
            h3_cell_to_parent(hex, {hex_res}) as hex,
            round(avg(t2m_mean) - 273.15, 2) as monthly_mean_temp
        FROM sampled
        WHERE 1=1
        AND h3_cell_to_lng(hex) between {bounds[0]} and {bounds[2]}
        AND h3_cell_to_lat(hex) between {bounds[1]} and {bounds[3]} 
        GROUP BY 1
    """ 

    data = con.execute(query).df()

    print(f"{data.T=}")

    return data
