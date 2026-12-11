@fused.udf
def udf(min_acres: float = 20, year: str = "All"):
    fields = fused.load("load_fields")(limit=0)

    fields = fields[fields["acres"] >= float(min_acres)]
    if year and year != "All":
        fields = fields[fields["year"] == str(year)]

    return fields.sort_values("acres", ascending=False).reset_index(drop=True)
