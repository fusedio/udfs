@fused.udf
def udf(
    bounds: fused.types.Bounds = [-121.525, 37.70, -120.96, 38.06],
    year: int = 2024,
    crop_type: str = "",
    chip_len: int = 256,
    colored: bool = True,
    image_format: str = "png",
):
    import numpy as np

    common = fused.load("https://github.com/fusedio/udfs/tree/5b11e17/public/common/")
    tile = common.get_tiles(bounds, clip=True)

    input_tiff_path = f"s3://fused-asset/data/cdls/{year}_30m_cdls.tif"
    data = common.read_tiff(
        tile, input_tiff_path, output_shape=(chip_len, chip_len), return_colormap=True, cache_max_age="90d"
    )
    if data:
        array_int, metadata = data
    else:
        print("no data")
        return None

    if np.ma.is_masked(array_int):
        array_int = array_int.filled(0)
    array_int = np.asarray(array_int)

    array_int = filter_crops(array_int, crop_type, verbose=False)

    # Print out the top 20 classes
    print(crop_counts(array_int).head(20))
    colormap = metadata["colormap"]
    # Vectorized lookup table; values missing from the colormap are transparent
    lut = np.zeros((int(max(array_int.max(), max(colormap, default=0))) + 1, 4), dtype=np.uint8)
    for k, v in colormap.items():
        lut[int(k)] = v
    colored_array = lut[array_int].transpose(2, 0, 1)
    if crop_type:
        colored_array[3][array_int == 0] = 0  # filtered-out pixels are transparent

    if colored:
        if image_format.lower() in ("jpeg", "jpg"):  # best lossy compression
            return common.arr_to_bytes(colored_array[:3], format="JPEG", quality=75), bounds
        elif image_format.lower() == "webp":  # best lossless compression
            return common.arr_to_bytes(colored_array, format="WEBP", lossless=True), bounds
        elif image_format.lower() == "avif":
            return common.arr_to_bytes(colored_array, format="AVIF", lossless=True), bounds
        else:
            if image_format.lower() != "png":
                print(f"Warning: image_format={image_format} is ignored. Please pick from (png, jpg, jpeg, webp, avif)")
            return colored_array, bounds
    else:
        return array_int, bounds


@fused.cache
def crop_to_int(crop_type, verbose=True):
    import pandas as pd
    import requests

    url = "https://storage.googleapis.com/earthengine-stac/catalog/USDA/USDA_NASS_CDL.json"
    df_meta = pd.DataFrame(requests.get(url).json()["summaries"]["eo:bands"][0]["gee:classes"])
    mask = df_meta.description.map(lambda x: crop_type.lower() in x.lower())
    df_meta_masked = df_meta[mask]
    if verbose:
        print(f"{df_meta_masked=}")
        print("crop type options", df_meta.description.values)
    return df_meta_masked.value.values


@fused.cache
def int_to_crop(val):
    import requests
    import pandas as pd

    url = "https://storage.googleapis.com/earthengine-stac/catalog/USDA/USDA_NASS_CDL.json"
    df_meta = pd.DataFrame(requests.get(url).json()["summaries"]["eo:bands"][0]["gee:classes"]).set_index("value")
    return df_meta.loc[val].description


@fused.cache
def crop_type_list(crop_type):
    try:
        vals = [int(i) for i in crop_type.split(",")]
    except ValueError:
        vals = crop_to_int(crop_type, verbose=False)
    return vals


def filter_crops(arr, crop_type, verbose=True):
    import numpy as np

    if not crop_type:
        return arr
    values_to_keep = crop_type_list(crop_type)
    if len(values_to_keep) > 0:
        mask = np.isin(arr, values_to_keep, invert=True)
        arr[mask] = 0
        return arr
    else:
        print(f"{crop_type=} was not found in the list of crops")
        return arr


@fused.cache
def cdl_classes():
    import pandas as pd
    import requests

    url = "https://storage.googleapis.com/earthengine-stac/catalog/USDA/USDA_NASS_CDL.json"
    return pd.DataFrame(requests.get(url).json()["summaries"]["eo:bands"][0]["gee:classes"])


def crop_counts(arr):
    import numpy as np
    import pandas as pd

    unique_values, counts = np.unique(arr, return_counts=True)
    df = pd.DataFrame(counts, index=unique_values, columns=["n_pixel"]).sort_values(by="n_pixel", ascending=False)
    df_meta = cdl_classes()
    df = df_meta.set_index("value").join(df)[["description", "color", "n_pixel"]]
    df["color"] = "#" + df["color"]
    df.columns = ["crop_type", "color", "n_pixel"]
    df = df.sort_values("n_pixel", ascending=False)
    return df.dropna()


def crop_stats(df, n=100):
    stats = (
        df.groupby("data")
        .area.sum()
        .map(lambda x: round(x * 0.000247105, 2))  # conveting m2 to acre
        .sort_values(ascending=False)
        .to_frame("area (Acre)")
    )
    stats["name"] = stats.index.map(lambda x: int_to_crop(x, cache_verbose=False))
    return stats.head(n)
