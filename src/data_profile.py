import pandas as pd

FILE = "data/raw/CAvideos.csv"

df = pd.read_csv(FILE)

print("=" * 60)
print("YOUTUBE DATA PROFILE")
print("=" * 60)

print("\n1. SHAPE")
print(df.shape)

print("\n2. COLUMNS")
for col in df.columns:
    print(col)

print("\n3. DATA TYPES")
print(df.dtypes)

print("\n4. MISSING VALUES")
print(df.isnull().sum())

print("\n5. DUPLICATES")
print(df.duplicated().sum())

print("\n6. UNIQUE VALUES")
print("Videos:", df["video_id"].nunique())
print("Channels:", df["channel_title"].nunique())
print("Categories:", df["category_id"].nunique())

print("\n7. DATE RANGE")
print("Trending:", df["trending_date"].min(), "→", df["trending_date"].max())
print("Published:", df["publish_time"].min(), "→", df["publish_time"].max())

print("\n8. NUMERIC SUMMARY")
print(
    df[
        [
            "views",
            "likes",
            "dislikes",
            "comment_count"
        ]
    ].describe()
)

print("\n9. CATEGORY DISTRIBUTION")
print(df["category_id"].value_counts().sort_index())

print("\n10. BOOLEAN COLUMNS")

for col in [
    "comments_disabled",
    "ratings_disabled",
    "video_error_or_removed"
]:
    print(f"\n{col}")
    print(df[col].value_counts())

print("\nPROFILE COMPLETE")