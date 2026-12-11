### How caching works

- `@fused.udf(cache_max_age="1h")` keeps a UDF's result for an hour: same code + same parameters returns instantly.
- `@fused.cache` caches any function inside a UDF, like a slow download.
- Need a fresh run? *Invalidate cache* in the Runtime panel.
