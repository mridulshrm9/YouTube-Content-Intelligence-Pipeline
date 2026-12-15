from pathlib import Path
import json
import pandas as pd


# ============================================================
# YOUTUBE CONTENT INTELLIGENCE
# SILVER ETL PIPELINE
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[2]

RAW_DIR = BASE_DIR / "data" / "raw"
REFERENCE_DIR = BASE_DIR / "data" / "reference"
SILVER_DIR = BASE_DIR / "data" / "processed" / "silver"

REGIONS = [
    "CA", "DE", "FR", "GB", "IN",
    "JP", "KR", "MX", "RU", "US"
]


# ============================================================
# 1. LOAD CATEGORY MAPPING
# ============================================================

def load_category_mapping(region):
    """
    Loads:
        {REGION}_category_id.json

    Returns:
        category_id -> category_name
    """

    json_file = REFERENCE_DIR / f"{region}_category_id.json"

    with open(json_file, "r", encoding="utf-8") as f:
        data = json.load(f)

    mapping = {}

    for item in data.get("items", []):

        category_id = item.get("id")
        snippet = item.get("snippet", {})

        category_name = snippet.get("title")

        if category_id is not None and category_name:
            try:
                mapping[int(category_id)] = category_name
            except ValueError:
                pass

    return mapping


# ============================================================
# 2. READ CSV WITH ENCODING FALLBACK
# ============================================================

def read_csv_with_encoding_fallback(csv_file):
    """
    Reads the YouTube CSV as UTF-8.

    If a very small number of malformed UTF-8 bytes exist,
    they are replaced instead of causing the entire ETL to fail.
    """

    try:
        df = pd.read_csv(
            csv_file,
            encoding="utf-8",
            low_memory=False
        )

        print("Encoding used: utf-8")

        return df

    except UnicodeDecodeError:

        print("Standard UTF-8 decoding failed.")
        print("Retrying with malformed UTF-8 bytes replaced...")

        df = pd.read_csv(
            csv_file,
            encoding="utf-8",
            encoding_errors="replace",
            low_memory=False
        )

        print(
            "Encoding used: utf-8 "
            "(10 malformed characters replaced)"
        )

        return df


# ============================================================
# 3. PARSE TRENDING DATE
# ============================================================

def parse_trending_date(series):
    """
    Dataset format:

        YY.DD.MM

    Examples:

        17.14.11 -> 2017-11-14
        18.31.05 -> 2018-05-31
    """

    parts = series.astype("string").str.split(
        ".",
        expand=True
    )

    if parts.shape[1] != 3:
        raise ValueError(
            "Unexpected trending_date format. "
            "Expected YY.DD.MM"
        )

    year = pd.to_numeric(
        parts[0],
        errors="coerce"
    )

    day = pd.to_numeric(
        parts[1],
        errors="coerce"
    )

    month = pd.to_numeric(
        parts[2],
        errors="coerce"
    )

    year = 2000 + year

    return pd.to_datetime(
        {
            "year": year,
            "month": month,
            "day": day
        },
        errors="coerce"
    )


# ============================================================
# 4. PROCESS ONE REGION
# ============================================================

def process_region(region):

    print()
    print("=" * 70)
    print(f"PROCESSING REGION: {region}")
    print("=" * 70)

    csv_file = RAW_DIR / f"{region}videos.csv"

    category_file = (
        REFERENCE_DIR /
        f"{region}_category_id.json"
    )

    # --------------------------------------------------------
    # File existence checks
    # --------------------------------------------------------

    if not csv_file.exists():
        raise FileNotFoundError(
            f"CSV not found: {csv_file}"
        )

    if not category_file.exists():
        raise FileNotFoundError(
            f"Category JSON not found: {category_file}"
        )

    # --------------------------------------------------------
    # 1. Read CSV
    # --------------------------------------------------------

    print("Reading CSV...")

    df = read_csv_with_encoding_fallback(
        csv_file
    )

    rows_before = len(df)

    print(f"Rows before transformation: {rows_before:,}")
    print(f"Columns: {len(df.columns)}")

    # --------------------------------------------------------
    # 2. Add region
    # --------------------------------------------------------

    df["region"] = region

    # --------------------------------------------------------
    # 3. Parse trending date
    # --------------------------------------------------------

    print("Parsing trending_date...")

    df["trending_date"] = parse_trending_date(
        df["trending_date"]
    )

    # --------------------------------------------------------
    # 4. Parse publish time
    # --------------------------------------------------------

    print("Parsing publish_time...")

    df["publish_time"] = pd.to_datetime(
        df["publish_time"],
        errors="coerce",
        utc=True
    )

    # --------------------------------------------------------
    # 5. Category mapping
    # --------------------------------------------------------

    print("Loading category mapping...")

    category_mapping = load_category_mapping(
        region
    )

    df["category_id"] = pd.to_numeric(
        df["category_id"],
        errors="coerce"
    ).astype("Int64")

    df["category_name"] = df["category_id"].map(
        category_mapping
    )

    # --------------------------------------------------------
    # 6. Numeric columns
    # --------------------------------------------------------

    numeric_columns = [
        "views",
        "likes",
        "dislikes",
        "comment_count"
    ]

    for column in numeric_columns:

        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        )

    # --------------------------------------------------------
    # 7. Boolean columns
    # --------------------------------------------------------

    boolean_columns = [
        "comments_disabled",
        "ratings_disabled",
        "video_error_or_removed"
    ]

    for column in boolean_columns:

        df[column] = df[column].astype(
            "boolean"
        )

    # --------------------------------------------------------
    # 8. Text columns
    # --------------------------------------------------------

    text_columns = [
        "video_id",
        "title",
        "channel_title",
        "tags",
        "thumbnail_link",
        "description",
        "region",
        "category_name"
    ]

    for column in text_columns:

        if column in df.columns:

            df[column] = df[column].astype(
                "string"
            )

    # --------------------------------------------------------
    # 9. Remove duplicate observations
    # --------------------------------------------------------
    #
    # IMPORTANT:
    #
    # A video appearing on different trending dates is NOT
    # a duplicate.
    #
    # We only remove multiple rows having the same:
    #
    #     video_id + trending_date + region
    #
    # --------------------------------------------------------

    duplicate_count = df.duplicated(
        subset=[
            "video_id",
            "trending_date",
            "region"
        ]
    ).sum()

    print()
    print(
        "Duplicate video/date/region observations:",
        duplicate_count
    )

    if duplicate_count > 0:

        print(
            f"Removing {duplicate_count:,} duplicates..."
        )

        df = df.drop_duplicates(
            subset=[
                "video_id",
                "trending_date",
                "region"
            ],
            keep="first"
        )

    # --------------------------------------------------------
    # 10. Reorder columns
    # --------------------------------------------------------

    desired_columns = [
        "video_id",
        "trending_date",
        "publish_time",
        "region",

        "title",
        "channel_title",

        "category_id",
        "category_name",

        "tags",

        "views",
        "likes",
        "dislikes",
        "comment_count",

        "comments_disabled",
        "ratings_disabled",
        "video_error_or_removed",

        "thumbnail_link",
        "description"
    ]

    existing_columns = [
        column
        for column in desired_columns
        if column in df.columns
    ]

    df = df[existing_columns]

    # --------------------------------------------------------
    # 11. Validation
    # --------------------------------------------------------

    print()
    print("VALIDATION")
    print("-" * 50)

    print(
        f"Rows after transformation: {len(df):,}"
    )

    print(
        "Unique videos:",
        f"{df['video_id'].nunique():,}"
    )

    print(
        "Unique channels:",
        f"{df['channel_title'].nunique():,}"
    )

    print(
        "Unique categories:",
        df["category_id"].nunique()
    )

    # --------------------------------------------------------
    # Date validation
    # --------------------------------------------------------

    invalid_trending_dates = int(
        df["trending_date"].isna().sum()
    )

    print(
        "Invalid trending dates:",
        invalid_trending_dates
    )

    if invalid_trending_dates == 0:

        print(
            "Trending date range:",
            df["trending_date"].min(),
            "→",
            df["trending_date"].max()
        )

    # --------------------------------------------------------
    # Publish date validation
    # --------------------------------------------------------

    invalid_publish_dates = int(
        df["publish_time"].isna().sum()
    )

    print(
        "Invalid publish times:",
        invalid_publish_dates
    )

    # --------------------------------------------------------
    # Description validation
    # --------------------------------------------------------

    missing_descriptions = int(
        df["description"].isna().sum()
    )

    print(
        "Missing descriptions:",
        missing_descriptions
    )

    # --------------------------------------------------------
    # Category validation
    # --------------------------------------------------------

    missing_category_names = int(
        df["category_name"].isna().sum()
    )

    print(
        "Missing category names:",
        missing_category_names
    )

    # --------------------------------------------------------
    # Final duplicate validation
    # --------------------------------------------------------

    remaining_duplicates = int(
        df.duplicated(
            subset=[
                "video_id",
                "trending_date",
                "region"
            ]
        ).sum()
    )

    print(
        "Remaining duplicate observations:",
        remaining_duplicates
    )

    # --------------------------------------------------------
    # Required field validation
    # --------------------------------------------------------

    missing_video_ids = int(
        df["video_id"].isna().sum()
    )

    print(
        "Missing video IDs:",
        missing_video_ids
    )

    # --------------------------------------------------------
    # 12. Write Parquet
    # --------------------------------------------------------

    output_dir = (
        SILVER_DIR /
        f"region={region}"
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    output_file = (
        output_dir /
        "data.parquet"
    )

    print()
    print("Writing Parquet...")

    df.to_parquet(
        output_file,
        engine="pyarrow",
        compression="snappy",
        index=False
    )

    file_size_mb = (
        output_file.stat().st_size /
        (1024 * 1024)
    )

    print(
        f"Silver file: {output_file}"
    )

    print(
        f"File size: {file_size_mb:.2f} MB"
    )

    print()
    print(f"✓ {region} COMPLETE")

    # --------------------------------------------------------
    # Return summary
    # --------------------------------------------------------

    return {
        "region": region,
        "rows_before": rows_before,
        "rows_after": len(df),
        "unique_videos": df["video_id"].nunique(),
        "unique_channels": df["channel_title"].nunique(),
        "unique_categories": df["category_id"].nunique(),
        "missing_descriptions": missing_descriptions,
        "missing_category_names": missing_category_names,
        "duplicate_rows_removed": int(
            duplicate_count
        ),
        "remaining_duplicates": remaining_duplicates,
        "invalid_trending_dates": invalid_trending_dates,
        "invalid_publish_times": invalid_publish_dates,
        "output_file": str(output_file),
        "file_size_mb": round(
            file_size_mb,
            2
        )
    }


# ============================================================
# 5. MAIN PIPELINE
# ============================================================

def main():

    SILVER_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    print("=" * 70)
    print("YOUTUBE CONTENT INTELLIGENCE")
    print("SILVER ETL PIPELINE")
    print("=" * 70)

    results = []

    for region in REGIONS:

        try:

            result = process_region(
                region
            )

            results.append(
                result
            )

        except Exception as error:

            print()
            print("=" * 70)
            print(f"❌ ERROR PROCESSING {region}")
            print("=" * 70)
            print(
                f"Reason: {error}"
            )

            raise

    # ========================================================
    # FINAL SUMMARY
    # ========================================================

    summary = pd.DataFrame(
        results
    )

    print()
    print("=" * 70)
    print("SILVER ETL COMPLETE")
    print("=" * 70)

    print()

    print(
        summary.to_string(
            index=False
        )
    )

    # --------------------------------------------------------
    # Overall statistics
    # --------------------------------------------------------

    print()
    print("=" * 70)
    print("OVERALL SILVER DATASET")
    print("=" * 70)

    print(
        "Total rows before:",
        f"{summary['rows_before'].sum():,}"
    )

    print(
        "Total rows after:",
        f"{summary['rows_after'].sum():,}"
    )

    print(
        "Total duplicates removed:",
        f"{summary['duplicate_rows_removed'].sum():,}"
    )

    print(
        "Total invalid trending dates:",
        f"{summary['invalid_trending_dates'].sum():,}"
    )

    print(
        "Total invalid publish times:",
        f"{summary['invalid_publish_times'].sum():,}"
    )

    print()
    print(
        "Silver output directory:"
    )

    print(
        SILVER_DIR
    )


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    main()