
from pathlib import Path
import pandas as pd


def load_patient_data():
    """Load patient records from the raw CSV file."""

    project_root = Path(__file__).resolve().parents[1]
    file_path = project_root / "data" / "raw" / "patients.csv"

    if not file_path.exists():
        raise FileNotFoundError(f"Dataset not found: {file_path}")

    df = pd.read_csv(file_path)

    print("\nDATA INGESTION SUCCESSFUL")
    print("-------------------------")
    print(f"File: {file_path.name}")
    print(f"Total records: {len(df)}")
    print(f"Total columns: {len(df.columns)}")

    return df


def profile_patient_data(df):
    """Inspect the dataset for quality issues."""

    print("\nDATASET PREVIEW")
    print("-------------------------")
    print(df.head())

    print("\nCOLUMN DATA TYPES")
    print("-------------------------")
    print(df.dtypes)

    print("\nMISSING VALUES")
    print("-------------------------")
    print(df.isnull().sum())

    print("\nDUPLICATE RECORDS")
    print("-------------------------")
    print(df.duplicated().sum())

    print("\nDATASET SUMMARY")
    print("-------------------------")
    print(df.describe(include="all"))


    print("\nPATIENT ID DUPLICATE CHECK")
    print("-------------------------")

    duplicate_ids = df[df.duplicated(
        subset=["patient_id"], keep=False
    )]

    print("Duplicate patient IDs:", duplicate_ids["patient_id"].nunique())
    print(duplicate_ids)

    print("\nINVALID VALUE CHECK")
    print("-------------------------")

    print("Age below 0:", (df["age"] < 0).sum())
    print("Age above 120:", (df["age"] > 120).sum())
    print("Negative billing:", (df["billing_amount"] < 0).sum())
    print("Invalid length of stay:", (df["length_of_stay"] < 0).sum())



if __name__ == "__main__":
    patient_df = load_patient_data()
    profile_patient_data(patient_df)
