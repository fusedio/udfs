@fused.udf
def udf(min_acres: float = 50, save: int = 0):
    import io
    import pandas as pd

    folder = "fd://welcome_to_fused/"

    if int(save or 0) > 0:
        fields = fused.load("load_fields")(limit=0)
        big = fields[fields["acres"] >= float(min_acres)]
        buf = io.BytesIO()
        big.to_parquet(buf, index=False)
        fused.api.upload(buf.getvalue(), f"{folder}fields_over_{int(min_acres)}_acres.parquet")

    files = fused.api.list(folder, details=True)
    return pd.DataFrame(
        {
            "file": [f.file_name for f in files],
            "kb": [round(f.size / 1024, 1) for f in files],
            "last_modified": [f.last_modified for f in files],
            "path": [f"{folder}{f.file_name}" for f in files],
        },
        columns=["file", "kb", "last_modified", "path"],
    )
