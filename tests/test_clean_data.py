
import pandas as pd

from transformations.clean_data import clean_patient_data


def sample_patient_data():
    return pd.DataFrame({
        "patient_id": [1001, 1002, 1003, 1001, 1002],
        "age": [40, 60, None, 40, 65],
        "gender": ["Male", "Female", "Male", "Male", "Female"],
        "admission_type": [
            "Emergency", "Elective", "Urgent",
            "Emergency", "Emergency"
        ],
        "diagnosis": [
            "Diabetes", "Asthma", "Arthritis",
            "Diabetes", "Hypertension"
        ],
        "length_of_stay": [5, 3, 4, 5, 6],
        "billing_amount": [10000, 20000, None, 10000, 25000]
    })


def test_missing_values_are_handled():
    df = sample_patient_data()

    cleaned = clean_patient_data(df)

    assert cleaned.isnull().sum().sum() == 0


def test_duplicate_records_are_removed():
    df = sample_patient_data()

    cleaned = clean_patient_data(df)

    assert cleaned["patient_id"].is_unique
    assert not cleaned.duplicated().any()


def test_original_data_is_not_modified():
    df = sample_patient_data()
    original = df.copy(deep=True)

    clean_patient_data(df)

    pd.testing.assert_frame_equal(df, original)


def test_expected_number_of_records():
    df = sample_patient_data()

    cleaned = clean_patient_data(df)

    assert len(cleaned) == 3


def test_invalid_ages_are_handled():
    df = sample_patient_data()
    df.loc[0, "age"] = 150

    cleaned = clean_patient_data(df)

    assert cleaned["age"].between(0, 120).all()
