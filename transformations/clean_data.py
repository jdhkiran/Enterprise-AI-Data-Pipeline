
from pathlib import Path
import pandas as pd


def clean_patient_data(df):
    """Clean and validate healthcare patient records."""

    cleaned_df = df.copy()

    print("\nSTARTING DATA TRANSFORMATION")
    print("-----------------------------")
    print("Records before cleaning:", len(cleaned_df))

    # 1. Remove exact duplicate rows
    exact_duplicates = cleaned_df.duplicated().sum()
    cleaned_df = cleaned_df.drop_duplicates()

    print("Exact duplicates removed:", exact_duplicates)

    # 2. Remove duplicate patient IDs, keeping the first record
    duplicate_ids = cleaned_df["patient_id"].duplicated().sum()
    cleaned_df = cleaned_df.drop_duplicates(
        subset=["patient_id"],
        keep="first"
    )

    print("Duplicate patient IDs removed:", duplicate_ids)

    # 3. Validate age
    cleaned_df.loc[
        ~cleaned_df["age"].between(0, 120),
        "age"
    ] = float("nan")

    # 4. Validate billing amount
    cleaned_df.loc[
        cleaned_df["billing_amount"] < 0,
        "billing_amount"
    ] = float("nan")

    # 5. Validate length of stay
    cleaned_df.loc[
        cleaned_df["length_of_stay"] < 0,
        "length_of_stay"
    ] = float("nan")

    # 6. Handle missing numeric values using median
    age_median = cleaned_df["age"].median()
    billing_median = cleaned_df["billing_amount"].median()
    stay_median = cleaned_df["length_of_stay"].median()

    cleaned_df["age"] = cleaned_df["age"].fillna(age_median)
    cleaned_df["billing_amount"] = cleaned_df[
        "billing_amount"
    ].fillna(billing_median)

    cleaned_df["length_of_stay"] = cleaned_df[
        "length_of_stay"
    ].fillna(stay_median)

    # 7. Ensure correct data types
    cleaned_df["patient_id"] = cleaned_df["patient_id"].astype(int)
    cleaned_df["age"] = cleaned_df["age"].round().astype(int)
    cleaned_df["length_of_stay"] = cleaned_df[
        "length_of_stay"
    ].astype(int)

    print("\nTRANSFORMATION SUMMARY")
    print("-----------------------------")
    print("Records after cleaning:", len(cleaned_df))
    print("Remaining missing values:", cleaned_df.isnull().sum().sum())
    print("Remaining duplicates:", cleaned_df.duplicated().sum())

    return cleaned_df


def save_cleaned_data(df):
    """Save transformed records to the processed folder."""

    project_root = Path(__file__).resolve().parents[1]
    output_path = project_root / "data" / "processed" / "cleaned_patients.csv"

    output_path.parent.mkdir(parents=True, exist_ok=True)

    df.to_csv(output_path, index=False)

    print("\nCLEANED DATA SAVED")
    print("-----------------------------")
    print(output_path)


if __name__ == "__main__":

    project_root = Path(__file__).resolve().parents[1]
    input_path = project_root / "data" / "raw" / "patients.csv"

    patient_df = pd.read_csv(input_path)

    cleaned_df = clean_patient_data(patient_df)

    save_cleaned_data(cleaned_df)

    print("\nCLEANED DATA PREVIEW")
    print(cleaned_df.head())
