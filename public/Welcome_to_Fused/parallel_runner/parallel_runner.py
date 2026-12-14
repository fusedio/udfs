@fused.udf
def udf(n: int = 10):
    slow_udf = fused.load("slow_compute_udf")

    results = slow_udf.map([{"val": i} for i in range(n)])

    return results.df().reset_index(drop=True)
